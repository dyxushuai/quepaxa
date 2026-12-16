use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, IoSlice};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use quepaxa::{Frame, PersistId};
use quepaxa_multi::{BatchPersistId, GroupId, GroupPersist, PersistBatch, ShardId};

use super::format::{
    BATCH_HEADER_LEN, EncodedBatch, FLAG_RELOCATION, SECTOR_SIZE, recover_dir, scan_segment_bytes,
    segment_file_name,
};
use super::vectored::{BackendStats, VectoredSyncBackend};
use super::{AutoWalBackend, WalBackend, WalConfig, WalEngine, WalWriter};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-wal-test-{tag}-{}-{id}", std::process::id()));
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

fn make_batch(batch_id: u64, groups: Vec<GroupPersist>) -> PersistBatch {
    PersistBatch { id: BatchPersistId(batch_id), groups }
}

fn group_persist(group: u64, persist_id: u64, replace: bool, payloads: &[&[u8]]) -> GroupPersist {
    GroupPersist {
        group: GroupId(group),
        persist_id: PersistId(persist_id),
        mode: if replace { quepaxa::PersistMode::Replace } else { quepaxa::PersistMode::Append },
        records: payloads.iter().map(|p| frame(p)).collect(),
    }
}

#[test]
fn segmented_wal_preallocates_crc_verifies_and_round_trips_multi_group_ioslice() {
    let dir = TempDir::new("roundtrip");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.prefer_io_uring = false;

    let f1 = frame(b"alpha-record-001");
    let f2 = frame(b"beta-record-002");
    let f3 = frame(b"gamma-record-003");
    let recs1 = vec![f1.clone(), f2.clone()];
    let recs2 = vec![f3.clone()];
    let enc = EncodedBatch::encode(
        ShardId(3),
        99,
        0,
        vec![
            super::format::BatchGroupRef {
                group: GroupId(10),
                persist_id: PersistId(1),
                replace: false,
                removed: false,
                records: &recs1,
            },
            super::format::BatchGroupRef {
                group: GroupId(20),
                persist_id: PersistId(2),
                replace: false,
                removed: false,
                records: &recs2,
            },
        ],
    )
    .unwrap();
    assert_eq!(enc.aligned_len() % SECTOR_SIZE, 0);
    let slices = enc.io_slices();
    let total_slice_len: usize = slices.iter().map(|s| s.len()).sum();
    assert_eq!(total_slice_len, enc.aligned_len());

    let (mut writer, init_rec) =
        WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
    assert!(init_rec.groups.is_empty());
    let seg0 = dir.path().join(segment_file_name(0));
    assert_eq!(fs::metadata(&seg0).unwrap().len(), cfg.segment_size);

    writer
        .write_coalesced(&[
            (ShardId(0), make_batch(1, vec![group_persist(1, 1, false, &[b"g1-a", b"g1-b"])])),
            (ShardId(1), make_batch(2, vec![group_persist(2, 1, false, &[b"g2-a"])])),
        ])
        .unwrap();
    drop(writer);

    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.recovered_batches, 2);
    assert_eq!(rec.max_batch_per_shard.get(&ShardId(0)), Some(&1));
    assert_eq!(rec.max_batch_per_shard.get(&ShardId(1)), Some(&2));
    assert_eq!(rec.groups[&GroupId(1)], vec![Bytes::from_static(b"g1-a"), Bytes::from_static(b"g1-b")]);
    assert_eq!(rec.groups[&GroupId(2)], vec![Bytes::from_static(b"g2-a")]);
}

#[test]
fn torn_tail_truncated_sectors_crc_corruption_replace_and_tombstone_recovery() {
    let dir = TempDir::new("torn-tail");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.prefer_io_uring = false;

    {
        let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();
        w.write_coalesced(&[(
            ShardId(0),
            make_batch(1, vec![group_persist(5, 1, false, &[b"old-1", b"old-2"])]),
        )])
        .unwrap();
        w.write_coalesced(&[(
            ShardId(0),
            make_batch(2, vec![group_persist(5, 2, true, &[b"checkpoint-v2"])]),
        )])
        .unwrap();
        w.write_coalesced(&[(ShardId(0), make_batch(3, vec![group_persist(7, 1, false, &[b"to-remove"])]))])
            .unwrap();
        w.mark_group_removed(GroupId(7)).unwrap();
    }

    let seg_path = dir.path().join(segment_file_name(0));
    let clean_rec = recover_dir(dir.path()).unwrap();
    let valid_end = clean_rec.tail_valid_offset as usize;
    assert_eq!(clean_rec.groups.get(&GroupId(5)).unwrap(), &vec![Bytes::from_static(b"checkpoint-v2")]);
    assert!(!clean_rec.groups.contains_key(&GroupId(7)));
    assert!(clean_rec.tombstones.contains(&GroupId(7)));

    // 1. Append a valid 2-sector batch whose final sector was zero-filled by a crash (torn tail).
    let big_payload = vec![0xABu8; 900];
    let recs = vec![frame(&big_payload)];
    let enc = EncodedBatch::encode(
        ShardId(0),
        4,
        0,
        vec![super::format::BatchGroupRef {
            group: GroupId(5),
            persist_id: PersistId(3),
            replace: false,
            removed: false,
            records: &recs,
        }],
    )
    .unwrap();
    assert!(enc.aligned_len() >= 2 * SECTOR_SIZE);
    let mut raw = fs::read(&seg_path).unwrap();
    let mut torn_bytes = Vec::new();
    for s in enc.io_slices() {
        torn_bytes.extend_from_slice(&s);
    }
    // Zero out the trailing sector after the first SECTOR_SIZE bytes -> torn payload tail.
    torn_bytes[SECTOR_SIZE..].fill(0);
    raw[valid_end..valid_end + torn_bytes.len()].copy_from_slice(&torn_bytes);
    fs::write(&seg_path, &raw).unwrap();

    let rec_torn = recover_dir(dir.path()).unwrap();
    assert_eq!(rec_torn.tail_valid_offset, valid_end as u64);
    assert!(rec_torn.tail_dirty_end > rec_torn.tail_valid_offset);
    assert_eq!(rec_torn.groups[&GroupId(5)], vec![Bytes::from_static(b"checkpoint-v2")]);

    // 2. Partial trailing header (< BATCH_HEADER_LEN) truncated at EOF also recovers cleanly.
    let mut truncated = raw[..valid_end + 16].to_vec();
    fs::write(&seg_path, &truncated).unwrap();
    let rec_short = recover_dir(dir.path()).unwrap();
    assert_eq!(rec_short.tail_valid_offset, valid_end as u64);

    // 3. Corrupt header CRC before the tail -> Err(InvalidData).
    truncated.resize(cfg.segment_size as usize, 0);
    let mut hdr_corrupt = raw.clone();
    hdr_corrupt[32] ^= 0x01; // header_crc32c of batch 0
    fs::write(&seg_path, &hdr_corrupt).unwrap();
    assert_eq!(recover_dir(dir.path()).unwrap_err().kind(), io::ErrorKind::InvalidData);

    // 4. Corrupt payload CRC before the tail -> Err(InvalidData).
    let mut pay_corrupt = raw.clone();
    pay_corrupt[BATCH_HEADER_LEN + 2] ^= 0x80;
    fs::write(&seg_path, &pay_corrupt).unwrap();
    assert_eq!(recover_dir(dir.path()).unwrap_err().kind(), io::ErrorKind::InvalidData);

    // 5. Partial torn header truncated at EOF recovers cleanly.
    fs::write(&seg_path, &raw[..valid_end + 20]).unwrap();
    let rec_hdr_torn = recover_dir(dir.path()).unwrap();
    assert_eq!(rec_hdr_torn.tail_valid_offset, valid_end as u64);
}

#[test]
fn segment_gc_relocates_over_1000_idle_groups_and_recovers_cleanly() {
    let dir = TempDir::new("gc-relocate");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 48 * 1024;
    cfg.gc_segment_threshold = 3;
    cfg.prefer_io_uring = false;

    const IDLE_GROUPS: u64 = 1_050;
    let (mut w, _) = WalWriter::open_with_backend(cfg.clone(), VectoredSyncBackend::new()).unwrap();

    // Seed 1,050 idle groups in segment 0 in a few small batches so they fit in seg 0.
    for (next_bid, chunk_start) in (1u64..).zip((1..=IDLE_GROUPS).step_by(150)) {
        let chunk_end = (chunk_start + 149).min(IDLE_GROUPS);
        let groups: Vec<GroupPersist> = (chunk_start..=chunk_end)
            .map(|g| {
                let tag = format!("idle-{g:04}");
                GroupPersist {
                    group: GroupId(g),
                    persist_id: PersistId(1),
                    mode: quepaxa::PersistMode::Append,
                    records: vec![frame(tag.as_bytes())],
                }
            })
            .collect();
        w.write_coalesced(&[(ShardId(0), make_batch(next_bid, groups))]).unwrap();
    }

    // Now write an active group across multiple 48 KiB segments until seg 0 is GC'd.
    let active_group = GroupId(99_999);
    let hot_payload = vec![0x5Au8; 6 * 1024];
    for step in 0..40u64 {
        w.write_coalesced(&[(
            ShardId(1),
            make_batch(step + 1, vec![group_persist(active_group.0, step + 1, true, &[&hot_payload])]),
        )])
        .unwrap();
    }

    let m = w.metrics();
    assert!(m.segments_deleted >= 1, "expected old segments to be unlinked, got {m:?}");
    assert!(
        m.gc_relocated_groups >= IDLE_GROUPS,
        "expected >= {IDLE_GROUPS} relocated groups, got {}",
        m.gc_relocated_groups
    );
    assert!(m.gc_relocated_batches >= 1);
    assert!(m.live_segments <= cfg.gc_segment_threshold);
    assert!(!dir.path().join(segment_file_name(0)).exists(), "segment 0 must be deleted after GC");
    drop(w);

    let rec = recover_dir(dir.path()).unwrap();
    assert!(
        !rec.max_batch_per_shard.contains_key(&ShardId(u32::MAX)),
        "relocation sentinel must not enter shard map"
    );
    for g in 1..=IDLE_GROUPS {
        let expected = format!("idle-{g:04}");
        assert_eq!(rec.groups.get(&GroupId(g)).map(Vec::as_slice), Some(&[Bytes::from(expected)][..]));
    }
    assert_eq!(rec.groups.get(&active_group), Some(&vec![Bytes::from(hot_payload)]));

    // Check at least one surviving segment holds a FLAG_RELOCATION batch.
    let saw_reloc = rec.segment_seqs.iter().any(|&seq| {
        let bytes = fs::read(dir.path().join(segment_file_name(seq))).unwrap();
        let (batches, _, _) = scan_segment_bytes(&bytes).unwrap();
        batches.iter().any(|b| b.flags & FLAG_RELOCATION != 0)
    });
    assert!(saw_reloc, "expected surviving segment to carry FLAG_RELOCATION batch");
}

#[derive(Debug)]
struct SlowFirstBatchBackend {
    inner: VectoredSyncBackend,
    gate: Arc<(Mutex<usize>, Condvar)>,
    hold_until_queued: usize,
    shared_queued: Arc<AtomicU64>,
}

impl WalBackend for SlowFirstBatchBackend {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn register_segment(&mut self, file: &File) -> io::Result<()> {
        self.inner.register_segment(file)
    }

    fn write_batch_and_sync(
        &mut self,
        file: &File,
        offset: u64,
        slices: &[IoSlice<'_>],
    ) -> io::Result<usize> {
        if self.inner.stats().batches_written == 0 {
            // Briefly wait until concurrent submissions queue behind batch 0 (capped at 200ms).
            let deadline = Instant::now() + Duration::from_millis(200);
            while self.shared_queued.load(Ordering::Acquire) < self.hold_until_queued as u64
                && Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            let (lock, cv) = &*self.gate;
            let mut g = lock.lock().unwrap();
            *g += 1;
            cv.notify_all();
        }
        self.inner.write_batch_and_sync(file, offset, slices)
    }

    fn stats(&self) -> BackendStats {
        self.inner.stats()
    }
}

#[test]
fn group_commit_coalesces_32_plus_concurrent_groups_with_at_least_5x_fewer_fsyncs() {
    let dir = TempDir::new("coalesce");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 512 * 1024;
    cfg.prefer_io_uring = false;

    const GROUPS: usize = 40;
    let completions = Arc::new(Mutex::new(BTreeMap::<(ShardId, BatchPersistId), bool>::new()));
    let comp_cb = completions.clone();
    let queued = Arc::new(AtomicU64::new(0));
    let backend = SlowFirstBatchBackend {
        inner: VectoredSyncBackend::new(),
        gate: Arc::new((Mutex::new(0), Condvar::new())),
        hold_until_queued: GROUPS,
        shared_queued: queued.clone(),
    };

    let (engine, _) = WalEngine::open_with_backend(cfg, backend, move |shard, bid, ok| {
        comp_cb.lock().unwrap().insert((shard, bid), ok);
    })
    .unwrap();

    // Queue one initial batch so the writer enters its first write_batch_and_sync, then burst 39 more.
    engine.submit_batch(ShardId(0), make_batch(1, vec![group_persist(1, 1, false, &[b"init-0"])])).unwrap();
    queued.fetch_add(1, Ordering::Release);

    let barrier = Arc::new(Barrier::new(GROUPS - 1));
    let mut threads = Vec::new();
    for i in 1..GROUPS {
        let eng = engine.clone();
        let b = barrier.clone();
        let q = queued.clone();
        threads.push(std::thread::spawn(move || {
            let shard = (i % 8) as u32;
            let bid = (i + 1) as u64;
            let gid = (i + 1) as u64;
            b.wait();
            eng.submit_batch(
                ShardId(shard),
                make_batch(bid, vec![group_persist(gid, 1, false, &[format!("payload-{gid}").as_bytes()])]),
            )
            .unwrap();
            q.fetch_add(1, Ordering::Release);
        }));
    }
    for t in threads {
        t.join().unwrap();
    }
    engine.shutdown();

    let metrics = engine.metrics();
    assert_eq!(metrics.batches_submitted, GROUPS as u64);
    assert!(
        metrics.batches_submitted >= metrics.fsync_count.saturating_mul(5),
        "expected >= 5x fsync coalescing across {GROUPS} groups, got {metrics:?}"
    );

    let done = completions.lock().unwrap();
    assert_eq!(done.len(), GROUPS);
    assert!(done.values().all(|&ok| ok));

    let rec = recover_dir(dir.path()).unwrap();
    for i in 1..=GROUPS {
        assert!(rec.groups.contains_key(&GroupId(i as u64)), "missing group {i} after coalesced recovery");
    }
}

#[test]
fn auto_wal_backend_probe_fallback_and_real_io_uring_round_trip() {
    let dir = TempDir::new("auto-backend");
    let mut cfg = WalConfig::new(dir.path());
    cfg.segment_size = 16 * 1024;
    cfg.prefer_io_uring = false;

    let explicit_vec = AutoWalBackend::open(false);
    assert_eq!(explicit_vec.name(), "vectored-sync");
    assert!(!explicit_vec.is_io_uring());

    // Open with default AutoWalBackend::open(true): uses io_uring when kernel allows, or falls back cleanly.
    let done = Arc::new(Mutex::new(Vec::new()));
    let done_cb = done.clone();
    cfg.prefer_io_uring = true;
    let (eng, _) = WalEngine::open(cfg.clone(), move |s, b, ok| {
        done_cb.lock().unwrap().push((s, b, ok));
    })
    .unwrap();
    eng.submit_batch(ShardId(0), make_batch(1, vec![group_persist(1, 1, false, &[b"auto-v1"])])).unwrap();
    eng.shutdown();

    let rec = recover_dir(dir.path()).unwrap();
    assert_eq!(rec.groups[&GroupId(1)], vec![Bytes::from_static(b"auto-v1")]);
    assert_eq!(done.lock().unwrap().as_slice(), &[(ShardId(0), BatchPersistId(1), true)]);
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
#[test]
fn io_uring_eperm_and_enosys_fallback_to_vectored_sync_and_live_ring_writes() {
    use std::fs::OpenOptions;
    for errno in [libc::EPERM, libc::ENOSYS] {
        let dir = TempDir::new(&format!("uring-fallback-{errno}"));
        let backend = AutoWalBackend::open_with_probe_error(true, Some(errno));
        assert!(!backend.is_io_uring(), "errno {errno} must fall back");
        assert_eq!(backend.name(), "vectored-sync");

        let mut cfg = WalConfig::new(dir.path());
        cfg.segment_size = 16 * 1024;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_cb = seen.clone();
        let (eng, _) = WalEngine::open_with_backend(cfg, backend, move |s, b, ok| {
            seen_cb.lock().unwrap().push((s, b, ok));
        })
        .unwrap();
        eng.submit_batch(ShardId(2), make_batch(7, vec![group_persist(42, 1, false, &[b"fallback-ok"])]))
            .unwrap();
        eng.shutdown();

        let rec = recover_dir(dir.path()).unwrap();
        assert_eq!(rec.groups[&GroupId(42)], vec![Bytes::from_static(b"fallback-ok")]);
        assert_eq!(seen.lock().unwrap().as_slice(), &[(ShardId(2), BatchPersistId(7), true)]);
    }

    // Exercise live io_uring ring when kernel permits; also cleanly handles hosts returning EPERM/ENOSYS.
    let live = AutoWalBackend::open_with_probe_error(true, None);
    let tmp = TempDir::new("uring-live");
    let seg = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(tmp.path().join("probe.seg"))
        .unwrap();
    seg.set_len(4096).unwrap();

    let mut cfg = WalConfig::new(tmp.path().join("wal"));
    cfg.segment_size = 16 * 1024;
    cfg.prefer_io_uring = true;
    let was_uring = live.is_io_uring();
    let (eng, _) = WalEngine::open_with_backend(cfg, live, |_, _, _| {}).unwrap();
    eng.submit_batch(ShardId(0), make_batch(1, vec![group_persist(3, 1, false, &[b"uring-data"])])).unwrap();
    eng.shutdown();
    let metrics = eng.metrics();
    assert_eq!(metrics.is_io_uring, was_uring);
    assert_eq!(metrics.batches_submitted, 1);
    let rec = recover_dir(&tmp.path().join("wal")).unwrap();
    assert_eq!(rec.groups[&GroupId(3)], vec![Bytes::from_static(b"uring-data")]);
}
