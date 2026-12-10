//! Targeted regression tests for P1/P2 WAL hardening (K3, K5, K6, K16).

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use quepaxa::{Frame, PersistId};
use quepaxa_multi::{BatchPersistId, GroupId, GroupPersist, PersistBatch, ShardId};

use super::format::{BATCH_HEADER_LEN, EncodedBatch, SECTOR_SIZE, recover_dir, segment_file_name};
use super::vectored::VectoredSyncBackend;
use super::{WalConfig, WalEngine, WalWriter};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-wal-audit-{tag}-{}-{id}", std::process::id()));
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

fn frame(data: &[u8]) -> Frame {
    Frame::from_bytes(Bytes::copy_from_slice(data))
}

fn gp(group: u64, persist_id: u64, replace: bool, payloads: &[&[u8]]) -> GroupPersist {
    GroupPersist {
        group: GroupId(group),
        persist_id: PersistId(persist_id),
        mode: if replace { quepaxa::PersistMode::Replace } else { quepaxa::PersistMode::Append },
        records: payloads.iter().map(|p| frame(p)).collect(),
    }
}

#[test]
fn k3_and_k16_tombstones_survive_segment_gc_and_reject_writes() {
    let dir = TempDir::new("k3-k16");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 4096;
    cfg.gc_segment_threshold = 2;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch {
            id: BatchPersistId(1),
            groups: vec![gp(1, 1, false, &[b"alive"]), gp(2, 1, false, &[b"doomed"])],
        },
    )])
    .unwrap();
    w.mark_group_removed(GroupId(2)).unwrap();

    // K16: non-removed WAL writes targeting tombstoned GroupId(2) must be rejected.
    let err = w
        .write_coalesced(&[(
            ShardId(0),
            PersistBatch { id: BatchPersistId(2), groups: vec![gp(2, 2, false, &[b"resurrect"])] },
        )])
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // Rotate and trigger GC multiple times so all segments containing GroupId(2)'s tombstone
    // frames are deleted while `tombstones.bin` retains the tombstone.
    let pad = vec![b'x'; 2800];
    for seq in 3..12u64 {
        w.write_coalesced(&[(
            ShardId(0),
            PersistBatch { id: BatchPersistId(seq), groups: vec![gp(1, seq, true, &[&pad])] },
        )])
        .unwrap();
    }
    drop(w);

    let (_w2, rec) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();
    assert!(rec.tombstones.contains(&GroupId(2)), "tombstones.bin must survive full segment GC");
    assert!(!rec.groups.contains_key(&GroupId(2)), "deleted group must never resurrect");
}

#[test]
fn k5_out_of_order_tail_sector_flush_recovers_while_sealed_and_midlog_fail() {
    let dir = TempDir::new("k5-wal");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.gc_segment_threshold = 8;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(1), groups: vec![gp(1, 1, false, &[b"committed-1"])] },
    )])
    .unwrap();
    drop(w);

    // Write a 3-sector batch at offset 512, then zero ONLY its middle sector (sector 1 of tail)
    // and first sector (sector 0 of tail) leaving later tail sector non-zero.
    let seg0 = dir.path().join(segment_file_name(0));
    let before = recover_dir(dir.path()).unwrap().tail_valid_offset as usize;
    assert_eq!(before, SECTOR_SIZE);
    let big = vec![b'T'; 1200];
    let f2 = [frame(&big)];
    let batch2 = EncodedBatch::encode(
        ShardId(0),
        2,
        0,
        vec![super::format::BatchGroupRef {
            group: GroupId(1),
            persist_id: PersistId(2),
            replace: false,
            removed: false,
            records: &f2,
        }],
    )
    .unwrap();
    let mut raw = fs::read(&seg0).unwrap();
    let mut pos = before;
    for s in batch2.io_slices() {
        raw[pos..pos + s.len()].copy_from_slice(&s);
        pos += s.len();
    }
    // Case A: tail header sector zeroed while payload sector non-zero -> valid torn tail recovery.
    let mut case_a = raw.clone();
    case_a[before..before + SECTOR_SIZE].fill(0);
    fs::write(&seg0, &case_a).unwrap();
    let rec_a = recover_dir(dir.path()).unwrap();
    assert_eq!(rec_a.recovered_batches, 1);
    assert_eq!(rec_a.tail_valid_offset as usize, before);

    // Case B: mid-tail sector zeroed while header & last sector non-zero -> valid torn tail recovery.
    let mut case_b = raw.clone();
    case_b[before + SECTOR_SIZE..before + 2 * SECTOR_SIZE].fill(0);
    fs::write(&seg0, &case_b).unwrap();
    let rec_b = recover_dir(dir.path()).unwrap();
    assert_eq!(rec_b.recovered_batches, 1);
    assert_eq!(rec_b.tail_valid_offset as usize, before);

    // Case C: another complete valid batch follows the zeroed sector -> mid-log corruption!
    let mut case_c = case_b;
    let tail_after = before + batch2.aligned_len();
    let f3 = [frame(b"after-hole")];
    let batch3 = EncodedBatch::encode(
        ShardId(0),
        3,
        0,
        vec![super::format::BatchGroupRef {
            group: GroupId(1),
            persist_id: PersistId(3),
            replace: false,
            removed: false,
            records: &f3,
        }],
    )
    .unwrap();
    let mut p = tail_after;
    for s in batch3.io_slices() {
        case_c[p..p + s.len()].copy_from_slice(&s);
        p += s.len();
    }
    fs::write(&seg0, &case_c).unwrap();
    assert_eq!(recover_dir(dir.path()).unwrap_err().kind(), io::ErrorKind::InvalidData);

    // Case D: sealed non-tail segment corruption (corrupt seg0 header while seg1 exists) -> InvalidData.
    fs::write(&seg0, &raw).unwrap();
    let mut seg1 = vec![0u8; 4096];
    let mut f1 = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(dir.path().join(segment_file_name(1)))
        .unwrap();
    f1.write_all(&seg1).unwrap();
    let mut sealed_bad = fs::read(&seg0).unwrap();
    sealed_bad[before..before + BATCH_HEADER_LEN].fill(0);
    fs::write(&seg0, &sealed_bad).unwrap();
    assert_eq!(recover_dir(dir.path()).unwrap_err().kind(), io::ErrorKind::InvalidData);
    let _ = &mut seg1;
}

#[test]
fn k6_maybe_gc_failure_does_not_fail_synced_batch_and_relocation_chunks_oversized_group() {
    let dir = TempDir::new("k6-gc-chunk");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 8192;
    cfg.gc_segment_threshold = 2;
    cfg.prefer_io_uring = false;

    // Part 1: WalEngine isolates `maybe_gc()` error from already-synced batch acks.
    let done = Arc::new((Mutex::new(Vec::<(BatchPersistId, bool)>::new()), Condvar::new()));
    let done_cb = done.clone();
    let (engine, _) = WalEngine::open(cfg.clone(), move |_s, bid, ok| {
        let (lk, cv) = &*done_cb;
        lk.lock().unwrap().push((bid, ok));
        cv.notify_all();
    })
    .unwrap();

    // Write enough batches to rotate past segment 0 -> 1 -> 2, deleting seg0 manually right
    // before the batch that crosses `gc_segment_threshold = 2` so `maybe_gc` hits NotFound!
    let wait_count = |n: usize| {
        let (lk, cv) = &*done;
        let mut g = lk.lock().unwrap();
        let dl = Instant::now() + Duration::from_secs(5);
        while g.len() < n {
            assert!(Instant::now() < dl, "timed out waiting for {n} batches");
            let (ng, _) = cv.wait_timeout(g, Duration::from_millis(50)).unwrap();
            g = ng;
        }
        assert!(g.iter().all(|&(_, ok)| ok), "already-synced batch must receive ok=true: {g:?}");
    };

    let big = vec![b'R'; 5000];
    engine
        .submit_batch(
            ShardId(0),
            PersistBatch { id: BatchPersistId(1), groups: vec![gp(1, 1, false, &[&big])] },
        )
        .unwrap();
    wait_count(1);
    engine
        .submit_batch(
            ShardId(0),
            PersistBatch { id: BatchPersistId(2), groups: vec![gp(1, 2, true, &[&big])] },
        )
        .unwrap();
    wait_count(2);

    // Remove unpinned seg 0 behind WalWriter's back so next GC attempt fails in `maybe_gc`.
    let _ = fs::remove_file(dir.path().join(segment_file_name(0)));
    engine
        .submit_batch(
            ShardId(0),
            PersistBatch { id: BatchPersistId(3), groups: vec![gp(1, 3, true, &[&big])] },
        )
        .unwrap();
    wait_count(3);

    let gc_dl = Instant::now() + Duration::from_secs(2);
    while engine.metrics().gc_failures == 0 && Instant::now() < gc_dl {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(engine.metrics().gc_failures >= 1, "expected isolated gc_failures >= 1");
    engine.shutdown();

    // Part 2: `relocate_pinned_groups` chunks an oversized pinned group across multiple batches.
    let dir2 = TempDir::new("k6-reloc-chunk");
    let mut cfg2 = WalConfig::new(dir2.path());
    cfg2.segment_size = 8192;
    cfg2.gc_segment_threshold = 2;
    cfg2.prefer_io_uring = false;
    let (mut w, _) = WalWriter::open_with_backend(cfg2, VectoredSyncBackend::new()).unwrap();
    let piece = vec![b'P'; 2000];
    for i in 1..=5u64 {
        w.write_coalesced(&[(
            ShardId(0),
            PersistBatch { id: BatchPersistId(i), groups: vec![gp(9, i, false, &[&piece])] },
        )])
        .unwrap();
    }
    w.relocate_pinned_groups(&BTreeSet::from([GroupId(9)])).unwrap();
    assert!(
        w.metrics().gc_relocated_batches >= 2,
        "oversized group relocation should split across multiple chunks, got {}",
        w.metrics().gc_relocated_batches
    );
}

#[test]
fn k6_relocate_chunk2_failure_preserves_all_records_and_pins() {
    struct FailOnWriteN {
        inner: VectoredSyncBackend,
        fail_at: u64,
        writes: u64,
    }
    impl super::WalBackend for FailOnWriteN {
        fn name(&self) -> &'static str {
            "fault-sync"
        }
        fn write_batch_and_sync(
            &mut self,
            file: &fs::File,
            offset: u64,
            slices: &[io::IoSlice<'_>],
        ) -> io::Result<usize> {
            self.writes += 1;
            if self.writes == self.fail_at {
                return Err(io::Error::other("injected chunk 2 write failure"));
            }
            self.inner.write_batch_and_sync(file, offset, slices)
        }
        fn stats(&self) -> super::vectored::BackendStats {
            self.inner.stats()
        }
    }

    let dir = TempDir::new("k6-reloc-fail2");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 8192;
    cfg.gc_segment_threshold = 2;
    cfg.prefer_io_uring = false;

    let piece = vec![b'Z'; 2000];
    let backend = FailOnWriteN { inner: VectoredSyncBackend::new(), fail_at: 7, writes: 0 };
    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), backend).unwrap();
    // 5 normal batches = writes 1..=5, forcing multiple segments; Chunk 1 = write 6, Chunk 2 = write 7 (FAILS!).
    for i in 1..=5u64 {
        w.write_coalesced(&[(
            ShardId(0),
            PersistBatch { id: BatchPersistId(i), groups: vec![gp(9, i, false, &[&piece])] },
        )])
        .unwrap();
    }
    let err = w.relocate_pinned_groups(&BTreeSet::from([GroupId(9)])).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Other);
    drop(w);

    // Recovery MUST ignore the uncommitted FLAG_RELOC_PARTIAL Chunk 1 and keep all 5 original records + pin on seg 0.
    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.groups.get(&GroupId(9)).map(Vec::len), Some(5));
    assert_eq!(rec.group_pins.get(&GroupId(9)), Some(&0));

    // A healthy writer can subsequently finish GC cleanly without losing any record.
    let (mut w2, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
    w2.maybe_gc().unwrap();
    drop(w2);
    let rec2 = recover_dir(dir.path()).unwrap();
    assert_eq!(rec2.groups.get(&GroupId(9)).map(Vec::len), Some(5));
}

#[test]
fn k16_wal_engine_submit_batch_rejects_tombstoned_group_with_negative_ack() {
    let dir = TempDir::new("k16-engine");
    let mut cfg = WalConfig::new(dir.path());
    cfg.prefer_io_uring = false;
    let done = Arc::new((Mutex::new(Vec::<(BatchPersistId, bool)>::new()), Condvar::new()));
    let done_cb = done.clone();
    let (engine, _) = WalEngine::open(cfg, move |_s, bid, ok| {
        let (lk, cv) = &*done_cb;
        lk.lock().unwrap().push((bid, ok));
        cv.notify_all();
    })
    .unwrap();

    engine.mark_group_removed(GroupId(42)).unwrap();
    engine
        .submit_batch(
            ShardId(0),
            PersistBatch { id: BatchPersistId(99), groups: vec![gp(42, 1, false, &[b"nope"])] },
        )
        .unwrap();

    let (lk, cv) = &*done;
    let mut g = lk.lock().unwrap();
    let dl = Instant::now() + Duration::from_secs(3);
    while g.is_empty() {
        assert!(Instant::now() < dl);
        g = cv.wait_timeout(g, Duration::from_millis(25)).unwrap().0;
    }
    assert_eq!(*g, vec![(BatchPersistId(99), false)]);
    drop(g);
    engine.shutdown();
}

#[test]
fn k6_maybe_gc_terminates_without_livelock_when_pinned_span_exceeds_threshold() {
    let dir = TempDir::new("k6-gc-span");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 8192;
    cfg.gc_segment_threshold = 2;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
    let rec = vec![b'L'; 5000];
    // Write 5 uncompacted segments for GroupId(1) (> gc_segment_threshold=2); must not livelock.
    for i in 1..=5u64 {
        w.write_coalesced(&[(
            ShardId(0),
            PersistBatch { id: BatchPersistId(i), groups: vec![gp(1, i, false, &[&rec])] },
        )])
        .unwrap();
    }
    w.maybe_gc().unwrap();
    drop(w);

    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.groups.get(&GroupId(1)).map(Vec::len), Some(5));
}

#[test]
fn corrupted_tombstone_and_sealed_gc_scan_fail_with_invalid_data() {
    let dir = TempDir::new("corrupt-tombstone");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.gc_segment_threshold = 8;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap();
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch {
            id: BatchPersistId(1),
            groups: vec![gp(1, 1, false, &[b"k"]), gp(2, 1, false, &[b"x"])],
        },
    )])
    .unwrap();
    w.mark_group_removed(GroupId(2)).unwrap();
    drop(w);

    // Flip the first byte of the tombstone batch payload in seg0 and write a second segment
    // (`seg1`) so `seg0` is sealed (`is_tail = false`): both `recover_dir` and GC's
    // `scan_segment_for_groups(..., false)` must reject corruption instead of truncating.
    let seg0 = dir.path().join(segment_file_name(0));
    let mut raw = fs::read(&seg0).unwrap();
    raw[SECTOR_SIZE + BATCH_HEADER_LEN] ^= 0xff;
    fs::write(&seg0, &raw).unwrap();
    let seg1 = dir.path().join(segment_file_name(1));
    fs::write(&seg1, vec![0u8; 4096]).unwrap();
    assert_eq!(recover_dir(dir.path()).unwrap_err().kind(), io::ErrorKind::InvalidData);

    let mut accum = std::collections::BTreeMap::new();
    let mut pending = std::collections::BTreeMap::new();
    let targets = BTreeSet::from([GroupId(1)]);
    let err = super::recovery::scan_segment_for_groups(&seg0, &targets, &mut accum, &mut pending, false)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn c2_single_sector_payload_ending_in_zeros_bitflip_fails_and_is_not_wiped() {
    let dir = TempDir::new("c2-tail-bitflip");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.gc_segment_threshold = 8;
    cfg.prefer_io_uring = false;

    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(1), groups: vec![gp(1, 1, false, &[b"committed-1"])] },
    )])
    .unwrap();
    // Single-sector payload whose tail ends in 7 `0x00` bytes (like Durable v4 `Incarnation(1)`).
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(2), groups: vec![gp(1, 2, false, &[&[1, 0, 0, 0, 0, 0, 0, 0]])] },
    )])
    .unwrap();
    drop(w);

    let seg0 = dir.path().join(segment_file_name(0));
    let mut corrupted = fs::read(&seg0).unwrap();
    // Flip a bit in the non-zero byte of the payload so trailing `0x00` bytes stay zero.
    corrupted[SECTOR_SIZE + BATCH_HEADER_LEN + 24 + 4] ^= 0x02;
    fs::write(&seg0, &corrupted).unwrap();

    assert_eq!(recover_dir(dir.path()).unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        WalWriter::open_with_backend(cfg, VectoredSyncBackend::new()).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(fs::read(&seg0).unwrap(), corrupted, "corrupted tail batch must not be zero-wiped");
}

#[test]
fn h4_failed_relocation_write_scrubs_tail_and_allows_shorter_write_and_recovery() {
    use std::io::{Seek, SeekFrom};

    struct PartialFailRelocBackend {
        inner: VectoredSyncBackend,
        fail_at: u64,
        writes: u64,
    }
    impl super::WalBackend for PartialFailRelocBackend {
        fn name(&self) -> &'static str {
            "partial-fail-reloc"
        }
        fn write_batch_and_sync(
            &mut self,
            file: &fs::File,
            offset: u64,
            slices: &[io::IoSlice<'_>],
        ) -> io::Result<usize> {
            self.writes += 1;
            if self.writes == self.fail_at {
                let total: usize = slices.iter().map(|s| s.len()).sum();
                let mut f = file;
                f.seek(SeekFrom::Start(offset))?;
                f.write_all(&vec![0xA5u8; total.min(2048)])?;
                f.sync_data()?;
                return Err(io::Error::other("injected relocation write failure"));
            }
            self.inner.write_batch_and_sync(file, offset, slices)
        }
        fn stats(&self) -> super::vectored::BackendStats {
            self.inner.stats()
        }
    }

    let dir = TempDir::new("h4-scrub-reloc");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 4096;
    cfg.gc_segment_threshold = 2;
    cfg.prefer_io_uring = false;

    let backend = PartialFailRelocBackend { inner: VectoredSyncBackend::new(), fail_at: 3, writes: 0 };
    let (mut w, _) = WalWriter::open_with_backend(cfg, backend).unwrap();
    let rec_a = vec![b'A'; 2400];
    let rec_b = vec![b'B'; 2400];
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(1), groups: vec![gp(1, 1, false, &[&rec_a])] },
    )])
    .unwrap();
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(2), groups: vec![gp(2, 2, false, &[&rec_b])] },
    )])
    .unwrap();

    // Write #3: relocation fails after leaving dirty bytes at head_offset; H4 must scrub them.
    let err = w.relocate_pinned_groups(&BTreeSet::from([GroupId(1)])).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Other);

    // Subsequent shorter write (512B < 2560B dirty region) succeeds and recovers cleanly.
    w.write_coalesced_no_gc(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(3), groups: vec![gp(2, 3, false, &[b"short"])] },
    )])
    .unwrap();
    drop(w);

    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.groups.get(&GroupId(1)), Some(&vec![Bytes::from(rec_a)]));
    assert_eq!(rec.groups.get(&GroupId(2)), Some(&vec![Bytes::from(rec_b), Bytes::from_static(b"short")]));
}

#[test]
fn wal_medium_6_wave_mixed_valid_and_tombstoned_preserves_fifo_completion_order() {
    struct GateWriteNBackend {
        inner: VectoredSyncBackend,
        gate_on_write: u64,
        writes: u64,
        gate: Arc<(Mutex<(bool, bool)>, Condvar)>,
    }
    impl super::WalBackend for GateWriteNBackend {
        fn name(&self) -> &'static str {
            "gate-write"
        }
        fn write_batch_and_sync(
            &mut self,
            file: &fs::File,
            offset: u64,
            slices: &[io::IoSlice<'_>],
        ) -> io::Result<usize> {
            self.writes += 1;
            if self.writes == self.gate_on_write {
                let (lk, cv) = &*self.gate;
                let mut g = lk.lock().unwrap();
                g.0 = true;
                cv.notify_all();
                while !g.1 {
                    g = cv.wait(g).unwrap();
                }
            }
            self.inner.write_batch_and_sync(file, offset, slices)
        }
        fn stats(&self) -> super::vectored::BackendStats {
            self.inner.stats()
        }
    }

    let dir = TempDir::new("wal-m6-fifo");
    let mut cfg = WalConfig::new(dir.path());
    cfg.prefer_io_uring = false;

    let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
    let backend = GateWriteNBackend {
        inner: VectoredSyncBackend::new(),
        gate_on_write: 2,
        writes: 0,
        gate: gate.clone(),
    };
    let done = Arc::new((Mutex::new(Vec::<(ShardId, BatchPersistId, bool)>::new()), Condvar::new()));
    let done_cb = done.clone();
    let (engine, _) = WalEngine::open_with_backend(cfg, backend, move |s, bid, ok| {
        let (lk, cv) = &*done_cb;
        lk.lock().unwrap().push((s, bid, ok));
        cv.notify_all();
    })
    .unwrap();

    // Write #1: tombstone GroupId(2).
    engine.mark_group_removed(GroupId(2)).unwrap();

    // Write #2: warmup batch pauses inside backend so batches 11 (valid) and 12 (tombstoned)
    // land together in the same drain wave.
    engine
        .submit_batch(
            ShardId(0),
            PersistBatch { id: BatchPersistId(10), groups: vec![gp(1, 1, false, &[b"warmup"])] },
        )
        .unwrap();
    {
        let (lk, cv) = &*gate;
        let mut g = lk.lock().unwrap();
        let dl = Instant::now() + Duration::from_secs(3);
        while !g.0 {
            assert!(Instant::now() < dl, "timed out waiting for gated write");
            g = cv.wait_timeout(g, Duration::from_millis(25)).unwrap().0;
        }
    }

    engine
        .submit_batch(
            ShardId(0),
            PersistBatch { id: BatchPersistId(11), groups: vec![gp(1, 2, false, &[b"valid"])] },
        )
        .unwrap();
    engine
        .submit_batch(
            ShardId(0),
            PersistBatch { id: BatchPersistId(12), groups: vec![gp(2, 3, false, &[b"tombstoned"])] },
        )
        .unwrap();

    {
        let (lk, cv) = &*gate;
        lk.lock().unwrap().1 = true;
        cv.notify_all();
    }

    let (lk, cv) = &*done;
    let mut g = lk.lock().unwrap();
    let dl = Instant::now() + Duration::from_secs(3);
    while g.len() < 3 {
        assert!(Instant::now() < dl, "timed out waiting for wave completions: {g:?}");
        g = cv.wait_timeout(g, Duration::from_millis(25)).unwrap().0;
    }
    assert_eq!(
        *g,
        vec![
            (ShardId(0), BatchPersistId(10), true),
            (ShardId(0), BatchPersistId(11), true),
            (ShardId(0), BatchPersistId(12), false),
        ]
    );
    drop(g);
    engine.shutdown();
}

fn encode_raw_batch(flags: u16, replace: bool, removed: bool, payload: &[u8]) -> Vec<u8> {
    let recs = [frame(payload)];
    let enc = EncodedBatch::encode(
        ShardId(0),
        1,
        flags,
        vec![super::format::BatchGroupRef {
            group: GroupId(1),
            persist_id: PersistId(1),
            replace,
            removed,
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

fn recompute_header_crc(raw: &mut [u8]) {
    let crc = crc32c::crc32c(&raw[0..32]);
    raw[32..36].copy_from_slice(&crc.to_le_bytes());
}

fn recompute_payload_crc(raw: &mut [u8]) {
    let payload_len = u32::from_le_bytes(raw[24..28].try_into().unwrap()) as usize;
    let crc = crc32c::crc32c(&raw[BATCH_HEADER_LEN..BATCH_HEADER_LEN + payload_len]);
    raw[36..40].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn l2_qwal_v1_rejects_unknown_flags_nonzero_reserved_and_invalid_bool_bytes() {
    // Unknown flag bits are rejected at encode time.
    let recs = [frame(b"x")];
    let err = EncodedBatch::encode(
        ShardId(0),
        1,
        1 << 3,
        vec![super::format::BatchGroupRef {
            group: GroupId(1),
            persist_id: PersistId(1),
            replace: false,
            removed: false,
            records: &recs,
        }],
    )
    .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // Valid baseline batch for byte-level mutation with recomputed CRCs.
    let base = encode_raw_batch(0, false, false, b"valid-payload");

    // 1. Unknown batch header flags (bits outside WAL_KNOWN_FLAGS).
    for bad_flags in [1u16 << 3, 1u16 << 15, super::format::WAL_KNOWN_FLAGS | (1 << 4)] {
        let mut mutated = base.clone();
        mutated[6..8].copy_from_slice(&bad_flags.to_le_bytes());
        recompute_header_crc(&mut mutated);
        assert_eq!(
            super::format::scan_segment_bytes(&mutated).unwrap_err().kind(),
            io::ErrorKind::InvalidData,
            "unknown flags {bad_flags:#x} must be rejected"
        );
        assert_eq!(
            super::format::scan_segment_bytes_with_tail(&mutated, false).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    // 2. Non-zero batch header reserved bytes (28..32).
    for offset in 28..32 {
        let mut mutated = base.clone();
        mutated[offset] = 0x01;
        recompute_header_crc(&mut mutated);
        assert_eq!(
            super::format::scan_segment_bytes(&mutated).unwrap_err().kind(),
            io::ErrorKind::InvalidData,
            "non-zero header reserved byte at {offset} must be rejected"
        );
        assert_eq!(
            super::format::scan_segment_bytes_with_tail(&mutated, false).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    // 3. Non-zero group subheader reserved bytes (18..20).
    for offset in [BATCH_HEADER_LEN + 18, BATCH_HEADER_LEN + 19] {
        let mut mutated = base.clone();
        mutated[offset] = 0x42;
        recompute_payload_crc(&mut mutated);
        assert_eq!(
            super::format::scan_segment_bytes(&mutated).unwrap_err().kind(),
            io::ErrorKind::InvalidData,
            "non-zero subheader reserved byte at {offset} must be rejected"
        );
    }

    // 4. Invalid boolean bytes (> 1) in replace (sub[16]) and removed (sub[17]).
    for offset in [BATCH_HEADER_LEN + 16, BATCH_HEADER_LEN + 17] {
        for bad_bool in [2u8, 255u8] {
            let mut mutated = base.clone();
            mutated[offset] = bad_bool;
            recompute_payload_crc(&mut mutated);
            assert_eq!(
                super::format::scan_segment_bytes(&mutated).unwrap_err().kind(),
                io::ErrorKind::InvalidData,
                "invalid bool {bad_bool} at byte {offset} must be rejected"
            );
        }
    }

    // 5. Even in a multi-sector tail batch containing an all-zero sector inside payload,
    // invalid subheader fields with valid CRC must still fail with InvalidData (not torn-tail).
    let mut multi_zero_payload = encode_raw_batch(0, false, false, &vec![0u8; 1100]);
    multi_zero_payload[BATCH_HEADER_LEN + 16] = 2;
    recompute_payload_crc(&mut multi_zero_payload);
    assert_eq!(
        super::format::scan_segment_bytes(&multi_zero_payload).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );

    // 6. A torn zero sector followed by an invalid-flags batch does not treat it as valid after hole,
    // and non-zero reserved on disk fails recover_dir with InvalidData.
    let mut torn_then_bad_flags = vec![0u8; SECTOR_SIZE * 2];
    let mut bad_flags_batch = base.clone();
    bad_flags_batch[6..8].copy_from_slice(&(1u16 << 3).to_le_bytes());
    recompute_header_crc(&mut bad_flags_batch);
    torn_then_bad_flags[SECTOR_SIZE..SECTOR_SIZE + bad_flags_batch.len()].copy_from_slice(&bad_flags_batch);
    let (torn_batches, torn_pos, _) = super::format::scan_segment_bytes(&torn_then_bad_flags).unwrap();
    assert!(torn_batches.is_empty());
    assert_eq!(torn_pos, 0);

    let dir = TempDir::new("l2-recover-dir");
    let seg0 = dir.path().join(segment_file_name(0));
    let mut bad_tail_on_disk = base;
    bad_tail_on_disk[28] = 1;
    recompute_header_crc(&mut bad_tail_on_disk);
    fs::write(&seg0, &bad_tail_on_disk).unwrap();
    assert_eq!(recover_dir(dir.path()).unwrap_err().kind(), io::ErrorKind::InvalidData);
}

#[test]
fn l2_qtmb_v1_rejects_nonzero_reserved_bytes() {
    let dir = TempDir::new("l2-qtmb-reserved");
    let tombstones = BTreeSet::from([GroupId(7), GroupId(42)]);
    super::tombstones::save_tombstones(dir.path(), &tombstones).unwrap();
    assert_eq!(super::tombstones::load_tombstones(dir.path()).unwrap(), tombstones);

    let path = dir.path().join("tombstones.bin");
    let original = fs::read(&path).unwrap();
    for offset in [6usize, 7usize] {
        let mut mutated = original.clone();
        mutated[offset] = 0x01;
        let body_len = mutated.len() - 4;
        let crc = crc32c::crc32c(&mutated[..body_len]);
        mutated[body_len..].copy_from_slice(&crc.to_le_bytes());
        fs::write(&path, &mutated).unwrap();
        let err = super::tombstones::load_tombstones(dir.path()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "reserved byte {offset} must fail");
    }
}

#[test]
fn l1_failed_rotation_leaves_no_orphan_and_recovers_on_subsequent_rotation() {
    #[derive(Debug)]
    struct FailNthRegisterBackend {
        inner: VectoredSyncBackend,
        fail_register_call: u64,
        register_calls: u64,
    }
    impl super::WalBackend for FailNthRegisterBackend {
        fn name(&self) -> &'static str {
            "fail-register"
        }
        fn register_segment(&mut self, file: &fs::File) -> io::Result<()> {
            self.register_calls += 1;
            if self.register_calls == self.fail_register_call {
                return Err(io::Error::other("injected register_segment failure"));
            }
            self.inner.register_segment(file)
        }
        fn write_batch_and_sync(
            &mut self,
            file: &fs::File,
            offset: u64,
            slices: &[io::IoSlice<'_>],
        ) -> io::Result<usize> {
            self.inner.write_batch_and_sync(file, offset, slices)
        }
        fn stats(&self) -> super::vectored::BackendStats {
            self.inner.stats()
        }
    }

    // Part 1: Initial open failure cleans up initial seg-0 orphan.
    let init_dir = TempDir::new("l1-init-fail");
    let mut init_cfg = WalConfig::new(init_dir.path());
    init_cfg.segment_size = 4096;
    init_cfg.prefer_io_uring = false;
    let err = WalWriter::open_with_backend(
        init_cfg,
        FailNthRegisterBackend {
            inner: VectoredSyncBackend::new(),
            fail_register_call: 1,
            register_calls: 0,
        },
    )
    .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Other);
    assert!(fs::read_dir(init_dir.path()).unwrap().next().is_none(), "no orphan segment on initial fail");

    // Part 2: Rotation failure cleans up orphan seg-1, next rotation succeeds without EEXIST.
    let dir = TempDir::new("l1-rotate-orphan");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 4096;
    cfg.gc_segment_threshold = 4;
    cfg.prefer_io_uring = false;

    let backend = FailNthRegisterBackend {
        inner: VectoredSyncBackend::new(),
        fail_register_call: 2,
        register_calls: 0,
    };
    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), backend).unwrap();
    let payload_a = vec![b'A'; 2600];
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(1), groups: vec![gp(1, 1, false, &[&payload_a])] },
    )])
    .unwrap();

    // Batch 2 exceeds seg-0 remaining space and triggers rotation -> register_segment #2 fails!
    let payload_b = vec![b'B'; 2600];
    let err = w
        .write_coalesced(&[(
            ShardId(0),
            PersistBatch { id: BatchPersistId(2), groups: vec![gp(1, 2, false, &[&payload_b])] },
        )])
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Other);

    // No orphan seg-1 or *.tmp files may exist after failed rotation.
    let entries: Vec<String> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, vec![segment_file_name(0)], "unexpected files after failed rotation: {entries:?}");

    // Subsequent rotation must NOT hit EEXIST and must write seg-1 cleanly.
    w.write_coalesced(&[(
        ShardId(0),
        PersistBatch { id: BatchPersistId(2), groups: vec![gp(1, 2, false, &[&payload_b])] },
    )])
    .unwrap();
    drop(w);

    assert!(dir.path().join(segment_file_name(1)).exists());
    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.segment_seqs, vec![0, 1]);
    assert_eq!(rec.groups.get(&GroupId(1)), Some(&vec![Bytes::from(payload_a), Bytes::from(payload_b)]));

    // Part 3: Preallocation error before rename leaves no *.tmp or *.seg, and WalEngine::open cleans stale *.tmp.
    let err_prealloc = super::recovery::create_preallocated_segment(dir.path(), 99, u64::MAX).unwrap_err();
    assert!(!dir.path().join(segment_file_name(99)).exists());
    assert!(!dir.path().join("seg-0000000000000099.tmp").exists());
    let _ = err_prealloc;

    let stale_seg_tmp = dir.path().join("seg-0000000000000007.tmp");
    let stale_tmb_tmp = dir.path().join("tombstones.tmp");
    fs::write(&stale_seg_tmp, b"orphan").unwrap();
    fs::write(&stale_tmb_tmp, b"orphan").unwrap();
    let (engine, rec2) = WalEngine::open(cfg, |_, _, _| {}).unwrap();
    assert!(!stale_seg_tmp.exists(), "stale seg *.tmp must be cleaned on WalEngine::open");
    assert!(!stale_tmb_tmp.exists(), "stale tombstones.tmp must be cleaned on WalEngine::open");
    assert_eq!(rec2.segment_seqs, vec![0, 1]);
    engine.shutdown();
}
