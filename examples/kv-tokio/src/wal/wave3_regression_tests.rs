//! Wave 3 regression and property tests for RC-3 (QWAL v1 physical commit framing,
//! zero-payload bit-flip fail-closed detection, reopen durability barrier, and GC unlink ordering).

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use proptest::prelude::*;
use quepaxa::{Frame, PersistId, PersistMode};
use quepaxa_multi::{BatchPersistId, GroupId, GroupPersist, PersistBatch, ShardId};

use super::format::{SECTOR_SIZE, recover_dir, scan_segment_bytes_with_tail, segment_file_name};
use super::vectored::VectoredSyncBackend;
use super::{WalConfig, WalWriter};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-wal-w3-{tag}-{}-{id}", std::process::id()));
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

fn batch(id: u64, group: u64, payload: &[u8]) -> PersistBatch {
    PersistBatch {
        id: BatchPersistId(id),
        groups: vec![GroupPersist {
            group: GroupId(group),
            persist_id: PersistId(id),
            mode: PersistMode::Append,
            records: vec![Frame::from_bytes(Bytes::copy_from_slice(payload))],
        }],
    }
}

#[test]
fn p1_9_torn_coalesced_multi_shard_commit_recovers_instead_of_bricking() {
    let dir = TempDir::new("p1-9-coalesced-tear");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
    w.write_coalesced(&[(ShardId(0), batch(1, 1, b"committed-prefix"))]).unwrap();
    let prefix_end = recover_dir(dir.path()).unwrap().tail_valid_offset as usize;

    // Coalesce 2 shard batches into a single physical write_coalesced_no_gc transaction.
    w.write_coalesced_no_gc(&[
        (ShardId(0), batch(2, 10, &vec![0xAA; 700])),
        (ShardId(1), batch(1, 20, &vec![0xBB; 700])),
    ])
    .unwrap();
    drop(w);

    // Simulate out-of-order NVMe sector tear before fdatasync: sector 0 of the coalesced write
    // never reached disk (still preallocated zeros) while later sectors did.
    let seg0 = dir.path().join(segment_file_name(0));
    let mut raw = fs::read(&seg0).unwrap();
    raw[prefix_end..prefix_end + SECTOR_SIZE].fill(0);
    fs::write(&seg0, &raw).unwrap();

    let rec = recover_dir(dir.path())
        .expect("out-of-order torn coalesced physical commit must recover cleanly, not brick");
    assert_eq!(rec.tail_valid_offset as usize, prefix_end);
    assert_eq!(rec.groups.get(&GroupId(1)), Some(&vec![Bytes::from_static(b"committed-prefix")]));
    assert!(!rec.groups.contains_key(&GroupId(10)));
    assert!(!rec.groups.contains_key(&GroupId(20)));
}

#[test]
fn p1_10_bitflip_in_committed_zero_payload_batch_fails_closed_not_silent_truncation() {
    let dir = TempDir::new("p1-10-zero-payload");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.prefer_io_uring = false;

    let zero_payload = vec![0u8; 2048];
    let (mut w, _) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();
    w.write_coalesced(&[(ShardId(0), batch(1, 1, b"first"))]).unwrap();
    let second_start = recover_dir(dir.path()).unwrap().tail_valid_offset as usize;
    w.write_coalesced(&[(ShardId(0), batch(2, 2, &zero_payload))]).unwrap();
    let second_end = recover_dir(dir.path()).unwrap().tail_valid_offset as usize;
    drop(w);

    let seg0 = dir.path().join(segment_file_name(0));
    let original = fs::read(&seg0).unwrap();

    // Flip 1 bit in the middle of the committed zero-filled payload (and near the start).
    for offset in [second_start + 80, second_start + SECTOR_SIZE + 100, second_end - SECTOR_SIZE + 16] {
        let mut flipped = original.clone();
        flipped[offset] ^= 0x01;
        fs::write(&seg0, &flipped).unwrap();
        let err = recover_dir(dir.path()).expect_err(
            "1-bit corruption in a committed batch containing >=1024 zero bytes must fail closed",
        );
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "offset {offset} must yield InvalidData");
    }
}

#[cfg(unix)]
#[test]
fn p3_16_gc_remove_file_failure_preserves_segment_in_tracking_until_unlinked() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new("p3-16-gc-unlink");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 4096;
    cfg.gc_segment_threshold = 2;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();
    // Create 3 segments with replace checkpoints on group 1 so segment 0 is unpinned.
    for i in 1..=3u64 {
        let b = PersistBatch {
            id: BatchPersistId(i),
            groups: vec![GroupPersist {
                group: GroupId(1),
                persist_id: PersistId(i),
                mode: PersistMode::Replace,
                records: vec![Frame::from_bytes(Bytes::from(vec![i as u8; 3000]))],
            }],
        };
        w.write_coalesced_no_gc(&[(ShardId(0), b)]).unwrap();
    }
    let before = w.metrics().live_segments;
    assert!(before > 2, "expected >2 segments before GC, got {before}");

    // Make directory non-writable so fs::remove_file fails (skip assertion if running as root).
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o500)).unwrap();
    let res = w.maybe_gc();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    if res.is_ok() {
        return;
    }

    assert_eq!(
        w.metrics().live_segments,
        before,
        "failed fs::remove_file must not pop oldest_seq from live segment tracking"
    );
    assert!(dir.path().join(segment_file_name(0)).exists());

    // Once directory permissions are restored, a retry of maybe_gc succeeds and deletes segment 0.
    w.maybe_gc().unwrap();
    assert!(w.metrics().live_segments <= 2);
    assert!(!dir.path().join(segment_file_name(0)).exists());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn prop_zero_filled_committed_batch_never_silently_truncates_on_single_bit_flip(
        zero_len in 1024usize..=2560,
        flip_pos_pct in 0usize..100,
    ) {
        let dir = TempDir::new("prop-zero-flip");
        let mut cfg = WalConfig::new(dir.path());
        cfg.segment_size = 16 * 1024;
        cfg.prefer_io_uring = false;
        let (mut w, _) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();
        w.write_coalesced(&[(ShardId(0), batch(1, 1, &vec![0u8; zero_len]))]).unwrap();
        drop(w);

        let raw = fs::read(dir.path().join(segment_file_name(0))).unwrap();
        let (_, valid_end, _) = scan_segment_bytes_with_tail(&raw, true).unwrap();
        prop_assert!(valid_end > 0);
        let flip_idx = (flip_pos_pct * (valid_end - 1)) / 100;
        let mut mutated = raw.clone();
        mutated[flip_idx] ^= 0x80;
        match scan_segment_bytes_with_tail(&mutated, true) {
            Ok((batches, _, _)) => prop_assert_eq!(batches.len(), 1, "committed batch must never be silently dropped"),
            Err(e) => prop_assert_eq!(e.kind(), io::ErrorKind::InvalidData),
        }
    }

    #[test]
    fn prop_any_proper_sector_tear_of_coalesced_tail_commit_recovers_prior_prefix(
        n_shards in 2usize..=4,
        payload_len in 200usize..=900,
        tear_mask in 1u32..16,
    ) {
        let dir = TempDir::new("prop-coalesced-tear");
        let mut cfg = WalConfig::new(dir.path());
        cfg.segment_size = 32 * 1024;
        cfg.prefer_io_uring = false;

        let (mut w, _) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();
        w.write_coalesced(&[(ShardId(0), batch(1, 1, b"durable-base"))]).unwrap();
        let prefix_end = recover_dir(dir.path()).unwrap().tail_valid_offset as usize;

        let coalesced: Vec<(ShardId, PersistBatch)> = (0..n_shards)
            .map(|i| (ShardId(i as u32), batch(2, (i + 10) as u64, &vec![(i + 1) as u8; payload_len])))
            .collect();
        w.write_coalesced_no_gc(&coalesced).unwrap();
        let full_end = recover_dir(dir.path()).unwrap().tail_valid_offset as usize;
        drop(w);

        let commit_sectors = (full_end - prefix_end) / SECTOR_SIZE;
        prop_assert!(commit_sectors >= 2);
        let seg0 = dir.path().join(segment_file_name(0));
        let mut raw = fs::read(&seg0).unwrap();
        let mut zeroed_any = false;
        for s in 0..commit_sectors.min(4) {
            if (tear_mask >> s) & 1 == 1 {
                let start = prefix_end + s * SECTOR_SIZE;
                raw[start..start + SECTOR_SIZE].fill(0);
                zeroed_any = true;
            }
        }
        if !zeroed_any {
            raw[prefix_end..prefix_end + SECTOR_SIZE].fill(0);
        }
        fs::write(&seg0, &raw).unwrap();

        let rec = recover_dir(dir.path()).expect("torn coalesced tail must recover cleanly");
        prop_assert_eq!(rec.tail_valid_offset as usize, prefix_end);
        prop_assert_eq!(rec.groups.get(&GroupId(1)), Some(&vec![Bytes::from_static(b"durable-base")]));
    }
}
