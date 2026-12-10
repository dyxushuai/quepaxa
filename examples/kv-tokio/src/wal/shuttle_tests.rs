//! Systematic Shuttle concurrency tests for [`WalEngine`] multi-shard batching, backpressure,
//! `(ShardId, BatchPersistId)` completion routing, group removal fences, and shutdown.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, IoSlice};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use quepaxa::{Frame, PersistId};
use quepaxa_multi::{BatchPersistId, GroupId, GroupPersist, PersistBatch, ShardId};

use super::vectored::BackendStats;
use super::{WalBackend, WalConfig, WalEngine};
use crate::sync::{Arc, Mutex, thread};

static NEXT_TMP: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_TMP.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-wal-shuttle-{tag}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct MemSyncBackend {
    stats: BackendStats,
    fail_on_batch: Option<u64>,
}

impl WalBackend for MemSyncBackend {
    fn name(&self) -> &'static str {
        "mem-sync"
    }

    fn write_batch_and_sync(
        &mut self,
        _file: &File,
        _offset: u64,
        slices: &[IoSlice<'_>],
    ) -> io::Result<usize> {
        let next = self.stats.batches_written + 1;
        if self.fail_on_batch == Some(next) {
            return Err(io::Error::other("injected wal io failure"));
        }
        let len: usize = slices.iter().map(|s| s.len()).sum();
        self.stats.batches_written = next;
        self.stats.bytes_written += len as u64;
        self.stats.fsync_count += 1;
        Ok(len)
    }

    fn stats(&self) -> BackendStats {
        self.stats
    }
}

fn pct(iterations: usize, f: impl Fn() + Send + Sync + 'static) {
    let mut cfg = shuttle::Config::new();
    config_stack(&mut cfg);
    shuttle::Runner::new(shuttle::scheduler::PctScheduler::new_from_seed(17, 3, iterations), cfg).run(f);
}

fn dfs(f: impl Fn() + Send + Sync + 'static) {
    let mut cfg = shuttle::Config::new();
    config_stack(&mut cfg);
    shuttle::Runner::new(shuttle::scheduler::DfsScheduler::new(Some(300), false), cfg).run(f);
}

fn config_stack(cfg: &mut shuttle::Config) {
    cfg.stack_size = 1 << 20;
}

fn batch(shard: u32, bid: u64, group: u64, size: usize) -> PersistBatch {
    PersistBatch {
        id: BatchPersistId(bid),
        groups: vec![GroupPersist {
            group: GroupId(group),
            persist_id: PersistId(bid),
            mode: quepaxa::PersistMode::Append,
            records: vec![Frame::from_bytes(Bytes::from(vec![shard as u8 + 1; size]))],
        }],
    }
}

type DeliveryLog = Arc<Mutex<BTreeMap<ShardId, Vec<(BatchPersistId, bool)>>>>;

#[test]
fn multi_shard_submit_completion_routing_and_shutdown_dfs() {
    dfs(|| {
        let dir = TempDir::new("dfs-route");
        let mut cfg = WalConfig::new(&dir.0);
        cfg.segment_size = 4096;
        // Tight backpressure budget forces ShardWorkers to block on `drained` across interleavings.
        cfg.max_unwritten_bytes = 24;

        let delivered: DeliveryLog = Arc::new(Mutex::new(BTreeMap::new()));
        let cb_map = delivered.clone();

        let (wal, _) = WalEngine::open_with_backend(cfg, MemSyncBackend::default(), move |shard, bid, ok| {
            cb_map.lock().unwrap().entry(shard).or_default().push((bid, ok));
        })
        .unwrap();

        let mut workers = Vec::new();
        for s in 0..2u32 {
            let w = wal.clone();
            workers.push(thread::spawn(move || {
                w.submit_batch(ShardId(s), batch(s, 1, u64::from(s) + 1, 20)).unwrap();
                w.submit_batch(ShardId(s), batch(s, 2, u64::from(s) + 1, 20)).unwrap();
            }));
        }

        for h in workers {
            h.join().unwrap();
        }
        wal.shutdown();

        let guard = delivered.lock().unwrap();
        for s in 0..2u32 {
            let list = guard.get(&ShardId(s)).expect("missing shard completions");
            assert_eq!(list, &[(BatchPersistId(1), true), (BatchPersistId(2), true)]);
        }
    });
}

#[test]
fn concurrent_submissions_group_removal_and_shutdown_pct() {
    pct(120, || {
        let dir = TempDir::new("pct-remove");
        let mut cfg = WalConfig::new(&dir.0);
        cfg.segment_size = 4096;
        cfg.max_unwritten_bytes = 32;

        let delivered: Arc<Mutex<Vec<(ShardId, BatchPersistId, bool)>>> = Arc::new(Mutex::new(Vec::new()));
        let cb = delivered.clone();
        let (wal, _) = WalEngine::open_with_backend(cfg, MemSyncBackend::default(), move |s, bid, ok| {
            cb.lock().unwrap().push((s, bid, ok));
        })
        .unwrap();

        let mut handles = Vec::new();
        for s in 0..3u32 {
            let w = wal.clone();
            handles.push(thread::spawn(move || {
                for b in 1..=3u64 {
                    w.submit_batch(ShardId(s), batch(s, b, u64::from(s) * 10 + 1, 16)).unwrap();
                }
                if s == 1 {
                    w.mark_group_removed(GroupId(11)).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        wal.shutdown();

        let done = delivered.lock().unwrap();
        assert_eq!(done.len(), 9);
        for s in 0..3u32 {
            let bids: Vec<u64> =
                done.iter().filter(|(sid, _, ok)| *ok && sid.0 == s).map(|(_, b, _)| b.0).collect();
            assert_eq!(bids, vec![1, 2, 3]);
        }
    });
}

#[test]
fn storage_failure_unblocks_backpressured_waiters_and_rejects_removals_pct() {
    pct(100, || {
        let dir = TempDir::new("pct-fail");
        let mut cfg = WalConfig::new(&dir.0);
        cfg.segment_size = 4096;
        cfg.max_unwritten_bytes = 8;

        let delivered: Arc<Mutex<Vec<(ShardId, BatchPersistId, bool)>>> = Arc::new(Mutex::new(Vec::new()));
        let cb = delivered.clone();
        let backend = MemSyncBackend { stats: BackendStats::default(), fail_on_batch: Some(1) };
        let (wal, _) = WalEngine::open_with_backend(cfg, backend, move |s, bid, ok| {
            cb.lock().unwrap().push((s, bid, ok));
        })
        .unwrap();

        let w1 = wal.clone();
        let t1 = thread::spawn(move || {
            let r1 = w1.submit_batch(ShardId(0), batch(0, 1, 1, 32));
            let r2 = w1.submit_batch(ShardId(0), batch(0, 2, 1, 32));
            r1.is_err() || r2.is_err()
        });
        let w2 = wal.clone();
        let t2 = thread::spawn(move || w2.mark_group_removed(GroupId(2)).is_err());
        let submit_errored = t1.join().unwrap();
        let remove_errored = t2.join().unwrap();
        wal.shutdown();

        let done = delivered.lock().unwrap();
        assert!(submit_errored || remove_errored || done.iter().any(|&(_, _, ok)| !ok));
    });
}

#[test]
fn submit_batch_concurrent_with_shutdown_never_deadlocks_or_drops_pct() {
    pct(1000, || {
        let dir = TempDir::new("dfs-shut");
        let mut cfg = WalConfig::new(&dir.0);
        cfg.segment_size = 4096;
        cfg.max_unwritten_bytes = 8;

        let delivered: Arc<Mutex<Vec<(ShardId, BatchPersistId, bool)>>> = Arc::new(Mutex::new(Vec::new()));
        let cb = delivered.clone();
        let (wal, _) = WalEngine::open_with_backend(cfg, MemSyncBackend::default(), move |s, bid, ok| {
            cb.lock().unwrap().push((s, bid, ok));
        })
        .unwrap();

        let w1 = wal.clone();
        let t1 = thread::spawn(move || w1.submit_batch(ShardId(0), batch(0, 1, 1, 32)));
        let w2 = wal.clone();
        let t2 = thread::spawn(move || w2.shutdown());
        let res = t1.join().unwrap();
        t2.join().unwrap();

        let done = delivered.lock().unwrap();
        if res.is_ok() {
            assert_eq!(done.len(), 1, "accepted submit_batch must deliver completion before shutdown");
        }
    });
}
