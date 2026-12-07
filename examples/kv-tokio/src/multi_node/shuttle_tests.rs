//! Systematic Shuttle concurrency tests for [`ShardInbox`], [`WalMailbox`],
//! [`SnapshotCoordinator`], and multi-shard proposal/persist/commit handoffs.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, IoSlice};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use quepaxa::{Config, NodeId, Slot, Timestamp};
use quepaxa_multi::{
    BatchPersistId, GroupId, GroupSpec, MultiShard, MultiShardConfig, ShardId, SnapshotBudgetConfig,
    SnapshotRequest, shard_for_group,
};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::inbox::{RecvStatus, ShardInbox, WalMailbox};
use super::worker::ShardWorker;
use super::{ShardEv, SnapshotCoordinator};
use crate::client::{Cmd, Reply};
use crate::multi_apply::MultiApplier;
use crate::ops::{Applied, Request, Response};
use crate::peer_io::Peers;
use crate::sync::{Arc, Mutex, thread};
use crate::wal::vectored::BackendStats;
use crate::wal::{WalBackend, WalConfig, WalEngine};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-multi-shuttle-{tag}-{}-{id}", std::process::id()));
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
struct FastWalBackend {
    stats: BackendStats,
}

impl WalBackend for FastWalBackend {
    fn name(&self) -> &'static str {
        "shuttle-fast"
    }

    fn write_batch_and_sync(
        &mut self,
        _file: &File,
        _offset: u64,
        slices: &[IoSlice<'_>],
    ) -> io::Result<usize> {
        let len: usize = slices.iter().map(|s| s.len()).sum();
        self.stats.batches_written += 1;
        self.stats.bytes_written += len as u64;
        self.stats.fsync_count += 1;
        Ok(len)
    }

    fn stats(&self) -> BackendStats {
        self.stats
    }
}

fn run_dfs(max_iters: usize, f: impl Fn() + Send + Sync + 'static) {
    let mut cfg = shuttle::Config::new();
    cfg.stack_size = 1 << 20;
    shuttle::Runner::new(shuttle::scheduler::DfsScheduler::new(Some(max_iters), false), cfg).run(f);
}

fn run_pct(iterations: usize, f: impl Fn() + Send + Sync + 'static) {
    let mut cfg = shuttle::Config::new();
    cfg.stack_size = 1 << 20;
    shuttle::Runner::new(shuttle::scheduler::PctScheduler::new_from_seed(23, 3, iterations), cfg).run(f);
}

#[test]
fn shard_inbox_and_wal_mailbox_never_lose_wakeup_when_channel_full_dfs() {
    run_dfs(400, || {
        // Bounded cap=1 channel pre-filled with one WalReady event, just like a saturated shard inbox.
        let (tx, rx) = tmpsc::channel(1);
        tx.try_send(ShardEv::WalReady).unwrap();

        let mailbox = WalMailbox::default();
        let mb_writer = mailbox.clone();
        let writer = thread::spawn(move || {
            for id in 1..=4u64 {
                mb_writer.push(BatchPersistId(id), true);
                let _ = tx.try_send(ShardEv::WalReady);
            }
            drop(tx);
        });

        let mut inbox = ShardInbox::new(rx);
        let mut events = Vec::new();
        let mut drained = Vec::new();
        let mut seen = Vec::new();
        loop {
            let status = inbox.recv(None, &mut events);
            events.clear();
            mailbox.drain_into(&mut drained);
            seen.extend(drained.drain(..).map(|(id, ok)| {
                assert!(ok);
                id.0
            }));
            if status == RecvStatus::Closed && seen.len() == 4 {
                break;
            }
            if status == RecvStatus::Closed && seen.len() < 4 {
                mailbox.drain_into(&mut drained);
                seen.extend(drained.drain(..).map(|(id, _)| id.0));
                break;
            }
        }
        writer.join().unwrap();
        assert_eq!(seen, vec![1, 2, 3, 4]);
    });
}

#[test]
fn snapshot_coordinator_respects_budget_and_wakes_all_shards_fifo_pct() {
    run_pct(150, || {
        const SHARDS: usize = 2;
        const TOTAL_REQS: usize = 6;
        let coord = Arc::new(SnapshotCoordinator::new(SnapshotBudgetConfig {
            max_concurrent: 2,
            max_inflight_bytes: 1024,
        }));

        let mut txs = Vec::with_capacity(SHARDS);
        let mut rxs = Vec::with_capacity(SHARDS);
        for _ in 0..SHARDS {
            let (tx, rx) = tmpsc::channel(64);
            txs.push(tx);
            rxs.push(rx);
        }
        let shard_txs = Arc::new(txs);
        let completed = Arc::new(Mutex::new(BTreeSet::<u64>::new()));

        let mut shard_workers = Vec::new();
        for (sid, rx) in rxs.into_iter().enumerate() {
            let coord = coord.clone();
            let txs_w = shard_txs.clone();
            let done_w = completed.clone();
            shard_workers.push(thread::spawn(move || {
                let mut inbox = ShardInbox::new(rx);
                let mut evs = Vec::new();
                loop {
                    let status = inbox.recv(None, &mut evs);
                    let mut stop = false;
                    for ev in evs.drain(..) {
                        match ev {
                            ShardEv::SnapshotPermitReady { permit } => {
                                let (active, bytes, _) = coord.stats();
                                assert!(active <= 2);
                                assert!(bytes <= 1024);
                                done_w.lock().unwrap().insert(permit.group.0);
                                coord.release_and_notify(permit.id, &txs_w);
                            }
                            ShardEv::Shutdown => stop = true,
                            _ => {}
                        }
                    }
                    if stop || status == RecvStatus::Closed {
                        break;
                    }
                    let _ = sid;
                }
            }));
        }

        // Submit 6 snapshot requests of 512B each concurrently from two requester threads.
        let mut requesters = Vec::new();
        for half in 0..2u64 {
            let coord_r = coord.clone();
            let txs_r = shard_txs.clone();
            let done_r = completed.clone();
            requesters.push(thread::spawn(move || {
                for offset in 1..=3u64 {
                    let gid = GroupId(half * 3 + offset);
                    let req = SnapshotRequest {
                        group: gid,
                        peer: NodeId(1),
                        through: Slot(10),
                        estimated_bytes: 512,
                    };
                    if let Some(permit) = coord_r.request(req) {
                        let (active, bytes, _) = coord_r.stats();
                        assert!(active <= 2);
                        assert!(bytes <= 1024);
                        done_r.lock().unwrap().insert(permit.group.0);
                        coord_r.release_and_notify(permit.id, &txs_r);
                    }
                }
            }));
        }

        for r in requesters {
            r.join().unwrap();
        }
        // Wait until all 6 permits completed via release/notify wakeups, then shut down shard workers.
        loop {
            if completed.lock().unwrap().len() == TOTAL_REQS {
                break;
            }
            thread::yield_now();
        }
        for tx in shard_txs.iter() {
            let _ = tx.try_send(ShardEv::Shutdown);
        }
        for w in shard_workers {
            w.join().unwrap();
        }
        assert_eq!(coord.stats(), (0, 0, 0));
    });
}

#[test]
fn multi_shard_proposal_persist_and_linearizable_commit_handoff_pct() {
    run_pct(40, || {
        let dir = TempDir::new("pct-handoff");
        const SHARDS: usize = 2;
        let mut txs = Vec::with_capacity(SHARDS);
        let mut rxs = Vec::with_capacity(SHARDS);
        let mut mailboxes = Vec::with_capacity(SHARDS);
        for _ in 0..SHARDS {
            let (tx, rx) = tmpsc::channel(256);
            txs.push(tx);
            rxs.push(rx);
            mailboxes.push(WalMailbox::default());
        }
        let shard_txs = Arc::new(txs);
        let cb_txs = shard_txs.clone();
        let cb_mbs = mailboxes.clone();

        let mut wal_cfg = WalConfig::new(dir.0.join("wal"));
        wal_cfg.segment_size = 4096;
        wal_cfg.prefer_io_uring = false;
        let (wal, _) = WalEngine::open_with_backend(wal_cfg, FastWalBackend::default(), move |s, bid, ok| {
            let idx = s.0 as usize;
            cb_mbs[idx].push(bid, ok);
            let _ = cb_txs[idx].try_send(ShardEv::WalReady);
        })
        .unwrap();

        let mut shards: Vec<_> = (0..SHARDS)
            .map(|i| MultiShard::new(MultiShardConfig::new(ShardId(i as u32), SHARDS)).unwrap())
            .collect();
        let mut appliers = vec![MultiApplier::new(), MultiApplier::new()];

        // Pick two groups that map onto distinct shards.
        let g0 = GroupId(0);
        let s0 = shard_for_group(g0, SHARDS);
        let g1 = (1..100u64).map(GroupId).find(|&g| shard_for_group(g, SHARDS) != s0).unwrap();
        assert_ne!(shard_for_group(g0, SHARDS), shard_for_group(g1, SHARDS));
        let base_cfg = Config::new([1; 16], NodeId(0), vec![NodeId(0)], [7; 32]);
        for g in [g0, g1] {
            let idx = shard_for_group(g, SHARDS);
            let mut c = Config::new(g.to_cluster_id(), NodeId(0), vec![NodeId(0)], [g.0 as u8 + 1; 32]);
            c.probe_peer_rtt = false;
            shards[idx].create_group(Timestamp(0), GroupSpec::new(g, c)).unwrap();
            appliers[idx].register_group(g, NodeId(0), None);
        }

        let snap_coord = Arc::new(SnapshotCoordinator::new(SnapshotBudgetConfig::default()));
        let peers = Arc::new(Peers::default());
        let mut handles = Vec::new();
        for (i, ((shard, applier), rx)) in shards.into_iter().zip(appliers).zip(rxs).enumerate() {
            let worker = ShardWorker::new(
                ShardId(i as u32),
                SHARDS,
                shard,
                applier,
                wal.clone(),
                mailboxes[i].clone(),
                peers.clone(),
                snap_coord.clone(),
                shard_txs.clone(),
                dir.0.clone(),
                base_cfg.clone(),
            );
            handles.push(thread::spawn(move || worker.run(rx)));
        }

        let mut write_rxs = Vec::new();
        for g in [g0, g1] {
            let idx = shard_for_group(g, SHARDS);
            let (reply, rx) = oneshot::channel();
            shard_txs[idx]
                .try_send(ShardEv::Client {
                    group: g,
                    cmd: Cmd::Write(Request::Put {
                        key: format!("k-{}", g.0).into_bytes(),
                        value: format!("v-{}", g.0).into_bytes(),
                        prev_kv: false,
                    }),
                    reply,
                })
                .unwrap();
            write_rxs.push((g, rx));
        }

        for (g, mut rx) in write_rxs {
            loop {
                match rx.try_recv() {
                    Ok(Reply::Done(Applied { response: Response::Put { .. }, .. })) => break,
                    Ok(other) => panic!("unexpected write reply for {g:?}: {other:?}"),
                    Err(oneshot::error::TryRecvError::Empty) => thread::yield_now(),
                    Err(oneshot::error::TryRecvError::Closed) => panic!("write reply closed"),
                }
            }
        }

        // Now issue a linearizable read on both groups across distinct shards.
        for g in [g0, g1] {
            let idx = shard_for_group(g, SHARDS);
            let (reply, mut rx) = oneshot::channel();
            shard_txs[idx]
                .try_send(ShardEv::Client {
                    group: g,
                    cmd: Cmd::Read {
                        range: crate::ops::RangeReq::key(format!("k-{}", g.0).as_bytes()),
                        linearizable: true,
                    },
                    reply,
                })
                .unwrap();
            loop {
                match rx.try_recv() {
                    Ok(Reply::Done(Applied { response: Response::Range { kvs, .. }, .. })) => {
                        assert_eq!(kvs.len(), 1);
                        assert_eq!(&*kvs[0].1.value, format!("v-{}", g.0).as_bytes());
                        break;
                    }
                    Ok(other) => panic!("unexpected read reply for {g:?}: {other:?}"),
                    Err(oneshot::error::TryRecvError::Empty) => thread::yield_now(),
                    Err(oneshot::error::TryRecvError::Closed) => panic!("read reply closed"),
                }
            }
        }

        for tx in shard_txs.iter() {
            let _ = tx.try_send(ShardEv::Shutdown);
        }
        for h in handles {
            h.join().unwrap();
        }
        wal.shutdown();
    });
}
