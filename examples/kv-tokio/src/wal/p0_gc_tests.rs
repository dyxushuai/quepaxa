//! P0 regression tests for WAL segment GC relocation progress (`KV-C4`).

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use quepaxa::{Frame, PersistId, PersistMode};
use quepaxa_multi::{BatchPersistId, GroupId, GroupPersist, PersistBatch, ShardId};

use super::format::{recover_dir, segment_file_name};
use super::vectored::VectoredSyncBackend;
use super::{WalConfig, WalWriter};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-wal-p0gc-{tag}-{}-{id}", std::process::id()));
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

fn gp(group: u64, pid: u64, replace: bool, payload: &[u8]) -> GroupPersist {
    GroupPersist {
        group: GroupId(group),
        persist_id: PersistId(pid),
        mode: if replace { PersistMode::Replace } else { PersistMode::Append },
        records: vec![Frame::from_bytes(Bytes::copy_from_slice(payload))],
    }
}

#[test]
fn cold_group_above_max_reloc_batch_with_neighbor_pin_reclaims_segments() {
    let dir = TempDir::new("cold-10mib");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024 * 1024;
    cfg.gc_segment_threshold = 4;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();

    // Cold group holds 10 MiB (> 8 MiB max_reloc_batch_bytes, < 12 MiB 3/4 segment) in segment 0.
    let cold_payload = vec![0xC1u8; 10 * 1024 * 1024];
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(1), groups: vec![gp(1, 1, false, &cold_payload)] },
    )])
    .unwrap();

    // Neighbor group pins segment 1 (oldest_seq + 1) by rotating past 16 MiB.
    let neighbor_pad = vec![0xA2u8; 7 * 1024 * 1024];
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(2), groups: vec![gp(2, 1, false, &neighbor_pad)] },
    )])
    .unwrap();
    assert_eq!(w.metrics().live_segments, 2);

    // Hot group rotates segments 2..=5 while compacting itself via replace=true.
    let hot_payload = vec![0xB3u8; 10 * 1024 * 1024];
    for step in 1..=4u64 {
        w.write_coalesced(&[(
            ShardId(1),
            PersistBatch { id: BatchPersistId(step), groups: vec![gp(3, step, true, &hot_payload)] },
        )])
        .unwrap();
    }

    let m = w.metrics();
    assert!(m.segments_deleted >= 2, "GC must reclaim old segments past neighbor pin: {m:?}");
    assert!(m.gc_relocated_groups >= 2, "GC must relocate cold and neighbor groups: {m:?}");
    assert!(m.live_segments <= cfg.gc_segment_threshold, "live segments exceeded threshold: {m:?}");
    assert!(!dir.path().join(segment_file_name(0)).exists());
    assert!(!dir.path().join(segment_file_name(1)).exists());
    drop(w);

    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.groups.get(&GroupId(1)).map(|v| v[0].len()), Some(cold_payload.len()));
    assert_eq!(rec.groups.get(&GroupId(2)).map(|v| v[0].len()), Some(neighbor_pad.len()));
    assert_eq!(rec.groups.get(&GroupId(3)).map(|v| v[0].len()), Some(hot_payload.len()));
}

#[test]
fn cold_group_above_three_quarters_segment_with_neighbor_pin_reclaims_across_segments() {
    let dir = TempDir::new("cold-13mib");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024 * 1024;
    cfg.gc_segment_threshold = 3;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();

    // Cold group holds 13 MiB (>= 3/4 * 16 MiB, < 16 MiB) in segment 0.
    let cold_payload = vec![0xD4u8; 13 * 1024 * 1024];
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(1), groups: vec![gp(1, 1, false, &cold_payload)] },
    )])
    .unwrap();

    // Neighbor group pins segment 1.
    let neighbor_payload = vec![0xE5u8; 4 * 1024 * 1024];
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(2), groups: vec![gp(2, 1, false, &neighbor_payload)] },
    )])
    .unwrap();

    // Hot group rotates segments 2..=4 so reclaimable_to_head > 1.
    let hot_payload = vec![0xF6u8; 9 * 1024 * 1024];
    for step in 1..=3u64 {
        w.write_coalesced(&[(
            ShardId(1),
            PersistBatch { id: BatchPersistId(step), groups: vec![gp(3, step, true, &hot_payload)] },
        )])
        .unwrap();
    }

    let m = w.metrics();
    assert!(m.segments_deleted >= 2, "GC must reclaim segments when reloc_segs < reclaimable_to_head: {m:?}");
    assert!(m.live_segments <= cfg.gc_segment_threshold, "live segments exceeded threshold: {m:?}");
    drop(w);

    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.groups.get(&GroupId(1)).map(|v| v[0].len()), Some(cold_payload.len()));
    assert_eq!(rec.groups.get(&GroupId(2)).map(|v| v[0].len()), Some(neighbor_payload.len()));
    assert_eq!(rec.groups.get(&GroupId(3)).map(|v| v[0].len()), Some(hot_payload.len()));
}

#[test]
fn single_segment_from_head_with_three_quarters_pinned_avoids_net_zero_churn() {
    let dir = TempDir::new("net-zero-skip");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.gc_segment_threshold = 1;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();

    // Group 1 pins 12 KiB (= 3/4 of 16 KiB segment) in segment 0.
    let pinned_payload = vec![0x33u8; 12 * 1024];
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(1), groups: vec![gp(1, 1, false, &pinned_payload)] },
    )])
    .unwrap();

    // Group 2 rotates into segment 1 so only 1 segment separates from head.
    let head_payload = vec![0x44u8; 6 * 1024];
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(2), groups: vec![gp(2, 1, false, &head_payload)] },
    )])
    .unwrap();

    let m = w.metrics();
    assert_eq!(m.gc_relocated_batches, 0, "must not spin net-zero relocations with 1 segment to head: {m:?}");
    assert_eq!(m.segments_deleted, 0);
    assert_eq!(m.live_segments, 2);
}
