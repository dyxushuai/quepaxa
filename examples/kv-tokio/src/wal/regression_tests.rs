//! Regression tests for pre-allocated WAL segment torn-tail recovery.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use quepaxa::{Frame, PersistId};
use quepaxa_multi::{BatchPersistId, GroupId, GroupPersist, PersistBatch, ShardId};

use super::format::{BatchGroupRef, EncodedBatch, SECTOR_SIZE, recover_dir, segment_file_name};
use super::vectored::VectoredSyncBackend;
use super::{WalConfig, WalWriter};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-wal-reg-{tag}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn make_encoded_batch(batch_id: u64, payload: &[u8]) -> Vec<u8> {
    let recs = vec![Frame::from_bytes(Bytes::copy_from_slice(payload))];
    let enc = EncodedBatch::encode(
        ShardId(0),
        batch_id,
        0,
        vec![BatchGroupRef {
            group: GroupId(1),
            persist_id: PersistId(batch_id),
            replace: false,
            removed: false,
            records: &recs,
        }],
    )
    .unwrap();
    let mut out = Vec::with_capacity(enc.aligned_len());
    for s in enc.io_slices() {
        out.extend_from_slice(&s);
    }
    out
}

fn seed_one_batch(dir: &Path) -> (PathBuf, usize) {
    let mut cfg = WalConfig::new(dir);
    cfg.segment_size = 16 * 1024;
    cfg.prefer_io_uring = false;
    {
        let (mut w, _) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();
        w.write_coalesced(&[(
            ShardId(0),
            PersistBatch {
                id: BatchPersistId(1),
                groups: vec![GroupPersist {
                    group: GroupId(1),
                    persist_id: PersistId(1),
                    mode: quepaxa::PersistMode::Append,
                    records: vec![Frame::from_bytes(Bytes::from_static(b"committed"))],
                }],
            },
        )])
        .unwrap();
    }
    let seg_path = dir.join(segment_file_name(0));
    let clean = recover_dir(dir).unwrap();
    (seg_path, clean.tail_valid_offset as usize)
}

#[test]
fn torn_header_inside_preallocated_segment_recovers() {
    let dir = TempDir::new("torn-hdr-prealloc");
    let (seg_path, valid_end) = seed_one_batch(dir.path());
    let batch_bytes = make_encoded_batch(2, b"unflushed");

    let mut raw = fs::read(&seg_path).unwrap();
    raw[valid_end..valid_end + 16].copy_from_slice(&batch_bytes[..16]);
    fs::write(&seg_path, &raw).unwrap();

    let rec = recover_dir(dir.path()).expect("preallocated segment with 16B torn header must recover");
    assert_eq!(rec.tail_valid_offset, valid_end as u64);
    assert_eq!(rec.groups[&GroupId(1)], vec![Bytes::from_static(b"committed")]);
}

#[test]
fn torn_single_sector_payload_inside_preallocated_segment_recovers() {
    let dir = TempDir::new("torn-1sec-prealloc");
    let (seg_path, valid_end) = seed_one_batch(dir.path());
    let batch_bytes = make_encoded_batch(2, &[0x5Au8; 100]);
    assert_eq!(batch_bytes.len(), SECTOR_SIZE);

    let mut raw = fs::read(&seg_path).unwrap();
    raw[valid_end..valid_end + 80].copy_from_slice(&batch_bytes[..80]);
    fs::write(&seg_path, &raw).unwrap();

    let rec = recover_dir(dir.path()).expect("preallocated segment with torn 1-sector batch must recover");
    assert_eq!(rec.tail_valid_offset, valid_end as u64);
    assert_eq!(rec.groups[&GroupId(1)], vec![Bytes::from_static(b"committed")]);
}

#[test]
fn large_uncompacted_group_avoids_quadratic_gc_relocation_churn() {
    let dir = TempDir::new("gc-no-churn");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 64 * 1024;
    cfg.gc_segment_threshold = 4;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
    let big = vec![b'B'; 96 * 1024];
    for i in 1..=20u64 {
        w.write_coalesced(&[(
            ShardId(0),
            PersistBatch {
                id: BatchPersistId(i),
                groups: vec![GroupPersist {
                    group: GroupId(10),
                    persist_id: PersistId(i),
                    mode: quepaxa::PersistMode::Append,
                    records: vec![Frame::from_bytes(Bytes::copy_from_slice(&big))],
                }],
            },
        )])
        .unwrap();
    }
    let m = w.metrics();
    assert_eq!(
        m.gc_relocated_batches, 0,
        "uncompacted group spanning > gc_segment_threshold must not churn relocations: {m:?}"
    );
    assert!(m.segments_created <= 21, "expected O(N) segment creation without GC churn: {m:?}");
    drop(w);

    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.groups.get(&GroupId(10)).map(Vec::len), Some(20));

    // Once the oversized group is removed, GC reclaims all obsolete segments cleanly.
    let (mut w2, _) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();
    w2.mark_group_removed(GroupId(10)).unwrap();
    assert!(
        w2.metrics().live_segments <= 4,
        "removed group's segments must be reclaimed cleanly: {:?}",
        w2.metrics()
    );
}

#[test]
fn tainted_wave_prevents_durable_persist_id_hole() {
    use std::sync::{Arc, Mutex, mpsc};

    let dir = TempDir::new("wal-tainted-wave");
    let mut cfg = WalConfig::new(dir.path());
    cfg.prefer_io_uring = false;

    let done = Arc::new(Mutex::new(Vec::new()));
    let done_cb = done.clone();
    let (tx, rx) = mpsc::channel();
    let (wal, _) = super::WalEngine::open(cfg.clone(), move |_shard, bid, ok| {
        done_cb.lock().unwrap().push((bid, ok));
        let _ = tx.send((bid, ok));
    })
    .unwrap();

    // Permanently tombstone GroupId(2).
    wal.mark_group_removed(GroupId(2)).unwrap();

    // Wave 1: Batch(1) contains live G1(pid=0) + tombstoned G2 -> rejected, tainting G1.
    let b1 = PersistBatch {
        id: BatchPersistId(1),
        groups: vec![
            GroupPersist {
                group: GroupId(1),
                persist_id: PersistId(0),
                mode: quepaxa::PersistMode::Append,
                records: vec![Frame::from_bytes(Bytes::from_static(b"g1-pid0"))],
            },
            GroupPersist {
                group: GroupId(2),
                persist_id: PersistId(0),
                mode: quepaxa::PersistMode::Append,
                records: vec![Frame::from_bytes(Bytes::from_static(b"g2-tomb"))],
            },
        ],
    };
    wal.submit_batch(ShardId(0), b1).unwrap();
    // Force a second distinct drain wave by waiting for Batch(1)'s failure callback first.
    assert_eq!(rx.recv().unwrap(), (BatchPersistId(1), false));

    // Wave 2: Batch(2) appends G1(pid=1) before the shard processes the fence -> must also be rejected.
    let b2 = PersistBatch {
        id: BatchPersistId(2),
        groups: vec![GroupPersist {
            group: GroupId(1),
            persist_id: PersistId(1),
            mode: quepaxa::PersistMode::Append,
            records: vec![Frame::from_bytes(Bytes::from_static(b"g1-pid1"))],
        }],
    };
    wal.submit_batch(ShardId(0), b2).unwrap();
    assert_eq!(rx.recv().unwrap(), (BatchPersistId(2), false));
    wal.shutdown();

    let outcomes = done.lock().unwrap().clone();
    assert_eq!(outcomes, vec![(BatchPersistId(1), false), (BatchPersistId(2), false)]);
    let rec = recover_dir(dir.path()).unwrap();
    assert!(!rec.groups.contains_key(&GroupId(1)), "G1 must not have a pid=1 hole without pid=0");
}
