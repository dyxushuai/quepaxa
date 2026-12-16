//! Single-owner segmented WAL state machine (`WalWriter`, `WalConfig`, `WalMetrics`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, IoSlice};
use std::path::PathBuf;

use quepaxa::{Frame, PersistId};
use quepaxa_multi::{GroupId, PersistBatch, ShardId};

use super::format::{
    BatchGroupRef, EncodedBatch, FLAG_INTERNAL, FLAG_RELOC_PARTIAL, FLAG_RELOCATION, SECTOR_SIZE,
    WalRecovery, segment_file_name,
};
use super::fsutil::{create_dir_durably, sync_dir};
use super::recovery::{
    chunk_reloc_groups, cleanup_stale_tmp_files, create_preallocated_segment, max_reloc_batch_bytes,
    scan_segment_for_groups, should_relocate_pinned,
};
use super::tombstones::save_tombstones;
use super::vectored::{self, WalBackend};

/// Configuration for [`WalWriter`] and [`super::WalEngine`].
#[derive(Debug, Clone)]
pub struct WalConfig {
    /// Directory storing `wal-<seq:016>.seg` files.
    pub dir: PathBuf,
    /// Pre-allocated byte size of each segment file (clamped to `>= 4096`).
    pub segment_size: u64,
    /// Whether to prefer Linux `io_uring` (falling back automatically on `EPERM`/`ENOSYS`).
    pub prefer_io_uring: bool,
    /// Maximum live segment files retained before relocating cold groups and unlinking oldest.
    pub gc_segment_threshold: usize,
    /// Maximum unwritten record bytes queued before `submit_batch` blocks for backpressure.
    pub max_unwritten_bytes: u64,
}

impl WalConfig {
    /// Returns a [`WalConfig`] rooted at `dir` with 16 MiB segments and 4-segment GC threshold.
    #[must_use]
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            segment_size: 16 * 1024 * 1024,
            prefer_io_uring: true,
            gc_segment_threshold: 4,
            max_unwritten_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Cumulative WAL statistics snapshot.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WalMetrics {
    /// Active backend name (`"io-uring"` or `"vectored-sync"`).
    pub backend: &'static str,
    /// Whether `io_uring` is active.
    pub is_io_uring: bool,
    /// Number of logical [`PersistBatch`] items durably submitted across shards.
    pub batches_submitted: u64,
    /// Number of physical disk batches (`write_batch_and_sync` calls).
    pub physical_batches: u64,
    /// Total `fdatasync` calls completed.
    pub fsync_count: u64,
    /// Total aligned bytes written to WAL segments.
    pub bytes_written: u64,
    /// Segment files created.
    pub segments_created: u64,
    /// Old segment files unlinked by GC.
    pub segments_deleted: u64,
    /// Groups relocated from old segments into head by GC.
    pub gc_relocated_groups: u64,
    /// Relocation batches written by GC.
    pub gc_relocated_batches: u64,
    /// Number of non-fatal `maybe_gc` errors isolated from already-synced batches.
    pub gc_failures: u64,
    /// Currently live segment files on disk.
    pub live_segments: usize,
}

/// Single-owner segmented WAL state machine parameterized over a statically dispatched [`WalBackend`].
#[derive(Debug)]
pub struct WalWriter<B: WalBackend> {
    cfg: WalConfig,
    backend: B,
    head_seq: u64,
    head_file: File,
    head_offset: u64,
    segments: VecDeque<u64>,
    group_pins: BTreeMap<GroupId, u64>,
    group_max_seg: BTreeMap<GroupId, u64>,
    group_live_bytes: BTreeMap<GroupId, u64>,
    tombstones: BTreeSet<GroupId>,
    next_internal_batch: u64,
    batches_submitted: u64,
    segments_created: u64,
    segments_deleted: u64,
    gc_relocated_groups: u64,
    gc_relocated_batches: u64,
    gc_failures: u64,
    corrupt_head: bool,
}

impl<B: WalBackend> WalWriter<B> {
    /// Opens (or initializes) `cfg.dir`, recovers existing segments (stripping any torn tail),
    /// and pre-allocates an active head segment.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] on directory/file errors or non-tail WAL checksum corruption.
    #[cfg(test)]
    pub fn open_with_backend(cfg: WalConfig, backend: B) -> io::Result<(Self, WalRecovery)> {
        let rec = super::recovery::recover_dir(&cfg.dir)?;
        let writer = Self::open_with_backend_and_recovery(cfg, backend, &rec)?;
        Ok((writer, rec))
    }

    pub(crate) fn open_with_backend_and_recovery(
        mut cfg: WalConfig,
        mut backend: B,
        rec: &WalRecovery,
    ) -> io::Result<Self> {
        if cfg.segment_size < 4096 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "segment_size must be >= 4096"));
        }
        cfg.gc_segment_threshold = cfg.gc_segment_threshold.max(1);
        create_dir_durably(&cfg.dir)?;
        cleanup_stale_tmp_files(&cfg.dir)?;
        let mut group_live_bytes: BTreeMap<GroupId, u64> = BTreeMap::new();
        for (&gid, recs) in &rec.groups {
            if !rec.tombstones.contains(&gid) {
                let bytes = recs.iter().fold(0u64, |acc, r| acc.saturating_add(r.len() as u64));
                group_live_bytes.insert(gid, bytes);
            }
        }

        let mut segments: VecDeque<u64> = rec.segment_seqs.iter().copied().collect();
        let mut segments_created = 0u64;
        let mut created_initial = false;
        let (head_seq, head_file, head_offset) = if let Some(&last_seq) = segments.back() {
            sync_dir(&cfg.dir)?;
            let path = cfg.dir.join(segment_file_name(last_seq));
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            if rec.tail_dirty_end > rec.tail_valid_offset {
                let clear_len = (rec.tail_dirty_end - rec.tail_valid_offset) as usize;
                vectored::write_zeros_at(&file, rec.tail_valid_offset, clear_len)?;
            }
            let aligned_off = rec.tail_valid_offset.next_multiple_of(SECTOR_SIZE as u64);
            if file.metadata()?.len() < cfg.segment_size.max(aligned_off) {
                file.set_len(cfg.segment_size.max(aligned_off))?;
                file.sync_all()?;
            }
            (last_seq, file, aligned_off)
        } else {
            let seq = 0u64;
            let file = create_preallocated_segment(&cfg.dir, seq, cfg.segment_size)?;
            segments.push_back(seq);
            segments_created = 1;
            created_initial = true;
            (seq, file, 0u64)
        };

        if let Err(err) = backend.register_segment(&head_file) {
            if created_initial {
                drop(head_file);
                let _ = fs::remove_file(cfg.dir.join(segment_file_name(head_seq)));
                let _ = sync_dir(&cfg.dir);
            }
            return Err(err);
        }
        Ok(Self {
            cfg,
            backend,
            head_seq,
            head_file,
            head_offset,
            segments,
            group_pins: rec.group_pins.clone(),
            group_max_seg: rec.group_max_seg.clone(),
            group_live_bytes,
            tombstones: rec.tombstones.clone(),
            next_internal_batch: 1,
            batches_submitted: 0,
            segments_created,
            segments_deleted: 0,
            gc_relocated_groups: 0,
            gc_relocated_batches: 0,
            gc_failures: 0,
            corrupt_head: false,
        })
    }

    /// Returns whether `batch` contains any non-removed write for a tombstoned group (K16).
    #[must_use]
    pub fn batch_has_tombstone(&self, batch: &PersistBatch) -> bool {
        batch.groups.iter().any(|g| self.tombstones.contains(&g.group))
    }

    /// Records a GC failure isolated from batch durability acks.
    pub fn note_gc_failure(&mut self) {
        self.gc_failures += 1;
    }

    /// Writes one or more shard [`PersistBatch`]es in a single physical `write + fdatasync`
    /// transaction without running segment GC (isolating GC errors from durability acks, K6).
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if a group is tombstoned, or encoding, rotation, or disk sync fails.
    pub fn write_coalesced_no_gc(&mut self, batches: &[(ShardId, PersistBatch)]) -> io::Result<()> {
        if self.corrupt_head {
            return Err(io::Error::other("wal head dirty after failed write"));
        }
        if batches.is_empty() {
            return Ok(());
        }
        for (_, batch) in batches {
            for g in &batch.groups {
                if self.tombstones.contains(&g.group) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("cannot write WAL batch for tombstoned group {:?}", g.group),
                    ));
                }
            }
        }
        let mut encoded = Vec::with_capacity(batches.len());
        let mut total_aligned = 0usize;
        for (shard_id, batch) in batches {
            let refs: Vec<BatchGroupRef<'_>> = batch
                .groups
                .iter()
                .map(|g| BatchGroupRef {
                    group: g.group,
                    persist_id: g.persist_id,
                    replace: g.mode.is_replace(),
                    removed: false,
                    records: &g.records,
                })
                .collect();
            let enc = EncodedBatch::encode(*shard_id, batch.id.0, 0, refs)?;
            total_aligned = total_aligned
                .checked_add(enc.aligned_len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "coalesced WAL batch overflow"))?;
            encoded.push(enc);
        }

        if self.head_offset > 0 && self.head_offset + (total_aligned as u64) > self.cfg.segment_size {
            self.rotate_segment(self.cfg.segment_size.max(total_aligned as u64))?;
        }

        let mut slices: Vec<IoSlice<'_>> = Vec::new();
        for enc in &encoded {
            slices.extend(enc.io_slices());
        }
        let written = self.write_slices_and_sync(&slices)?;
        self.head_offset += written as u64;
        self.batches_submitted += batches.len() as u64;

        let seg = self.head_seq;
        for (_, batch) in batches {
            for g in &batch.groups {
                let bytes = g.records.iter().fold(0u64, |acc, f| acc.saturating_add(f.len() as u64));
                self.note_group_written(g.group, g.mode.is_replace(), seg, bytes);
            }
        }
        Ok(())
    }

    /// Writes one or more shard [`PersistBatch`]es in a single physical `write + fdatasync`
    /// transaction, rotating segments and running isolated GC when needed.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if a group is tombstoned or writing/syncing the batch fails.
    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn write_coalesced(&mut self, batches: &[(ShardId, PersistBatch)]) -> io::Result<()> {
        self.write_coalesced_no_gc(batches)?;
        if self.maybe_gc().is_err() {
            self.gc_failures += 1;
        }
        Ok(())
    }

    /// Appends a durable `GroupRemoved` marker, updates `tombstones.bin`, and clears pins (K3).
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if persisting `tombstones.bin` or writing/syncing the marker fails.
    pub fn mark_group_removed(&mut self, group: GroupId) -> io::Result<()> {
        let mut next_tombstones = self.tombstones.clone();
        next_tombstones.insert(group);
        save_tombstones(&self.cfg.dir, &next_tombstones)?;
        self.tombstones = next_tombstones;

        let bid = self.next_internal_batch;
        self.next_internal_batch += 1;
        let entry =
            [BatchGroupRef { group, persist_id: PersistId(0), replace: false, removed: true, records: &[] }];
        let enc = EncodedBatch::encode(ShardId(u32::MAX), bid, FLAG_INTERNAL, entry.to_vec())?;
        if self.head_offset > 0 && self.head_offset + (enc.aligned_len() as u64) > self.cfg.segment_size {
            self.rotate_segment(self.cfg.segment_size)?;
        }
        let slices = enc.io_slices();
        let written = self.write_slices_and_sync(&slices)?;
        self.head_offset += written as u64;
        self.group_pins.remove(&group);
        self.group_max_seg.remove(&group);
        self.group_live_bytes.remove(&group);
        if self.maybe_gc().is_err() {
            self.gc_failures += 1;
        }
        Ok(())
    }

    /// Forces segment GC until live segment count is at most `cfg.gc_segment_threshold`.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if reading, relocating, syncing, or unlinking fails.
    pub fn maybe_gc(&mut self) -> io::Result<()> {
        let initial_head = self.head_seq;
        while self.segments.len() > self.cfg.gc_segment_threshold {
            let Some(&oldest_seq) = self.segments.front() else {
                break;
            };
            if oldest_seq == self.head_seq || oldest_seq > initial_head {
                break;
            }
            let pinned: BTreeSet<GroupId> =
                self.group_pins.iter().filter_map(|(&g, &seq)| (seq == oldest_seq).then_some(g)).collect();
            if !pinned.is_empty() {
                if !should_relocate_pinned(
                    &self.segments,
                    &self.group_pins,
                    &self.group_live_bytes,
                    &pinned,
                    self.cfg.segment_size,
                    self.head_seq,
                ) {
                    break;
                }
                self.relocate_pinned_groups(&pinned)?;
            }
            let _ = self.segments.pop_front();
            fs::remove_file(self.cfg.dir.join(segment_file_name(oldest_seq)))?;
            sync_dir(&self.cfg.dir)?;
            self.segments_deleted += 1;
        }
        Ok(())
    }

    /// Returns a snapshot of WAL writer and backend metrics.
    #[must_use]
    pub fn metrics(&self) -> WalMetrics {
        let bs = self.backend.stats();
        WalMetrics {
            backend: self.backend.name(),
            is_io_uring: self.backend.name() == "io-uring",
            batches_submitted: self.batches_submitted,
            physical_batches: bs.batches_written,
            fsync_count: bs.fsync_count,
            bytes_written: bs.bytes_written,
            segments_created: self.segments_created,
            segments_deleted: self.segments_deleted,
            gc_relocated_groups: self.gc_relocated_groups,
            gc_relocated_batches: self.gc_relocated_batches,
            gc_failures: self.gc_failures,
            live_segments: self.segments.len(),
        }
    }

    fn note_group_written(&mut self, group: GroupId, replace: bool, seg: u64, bytes: u64) {
        if replace {
            self.group_pins.insert(group, seg);
            self.group_live_bytes.insert(group, bytes);
        } else {
            self.group_pins.entry(group).or_insert(seg);
            let entry = self.group_live_bytes.entry(group).or_insert(0);
            *entry = entry.saturating_add(bytes);
        }
        self.group_max_seg.insert(group, seg);
    }

    pub(crate) fn relocate_pinned_groups(&mut self, pinned: &BTreeSet<GroupId>) -> io::Result<()> {
        let max_seg =
            pinned.iter().filter_map(|g| self.group_max_seg.get(g).copied()).max().unwrap_or(self.head_seq);
        let mut accum: BTreeMap<GroupId, Vec<bytes::Bytes>> = BTreeMap::new();
        let mut pending_reloc: BTreeMap<GroupId, (u64, Vec<bytes::Bytes>)> = BTreeMap::new();
        for &seq in &self.segments {
            if seq > max_seg {
                break;
            }
            scan_segment_for_groups(
                &self.cfg.dir.join(segment_file_name(seq)),
                pinned,
                &mut accum,
                &mut pending_reloc,
                seq == self.head_seq,
            )?;
        }
        let frames_by_group: Vec<(GroupId, Vec<Frame>)> = accum
            .into_iter()
            .filter(|(g, recs)| !self.tombstones.contains(g) && !recs.is_empty())
            .map(|(g, recs)| (g, recs.into_iter().map(Frame::from_bytes).collect()))
            .collect();
        if frames_by_group.is_empty() {
            return Ok(());
        }
        let max_reloc_bytes = max_reloc_batch_bytes(self.cfg.segment_size) as usize;
        let chunks = chunk_reloc_groups(&frames_by_group, max_reloc_bytes);
        let multi = chunks.len() > 1;
        let flags = if multi { FLAG_RELOCATION | FLAG_RELOC_PARTIAL } else { FLAG_RELOCATION };
        let mut first_seq: BTreeMap<GroupId, u64> = BTreeMap::new();
        for chunk in &chunks {
            let refs: Vec<BatchGroupRef<'_>> = chunk
                .iter()
                .map(|&(g_idx, replace, s, e)| BatchGroupRef {
                    group: frames_by_group[g_idx].0,
                    persist_id: PersistId(0),
                    replace,
                    removed: false,
                    records: &frames_by_group[g_idx].1[s..e],
                })
                .collect();
            let seg = self.write_internal_reloc_batch(flags, refs)?;
            for &(g_idx, _, _, _) in chunk {
                first_seq.entry(frames_by_group[g_idx].0).or_insert(seg);
            }
        }
        if multi {
            let commit_refs: Vec<BatchGroupRef<'_>> = frames_by_group
                .iter()
                .map(|(gid, _)| BatchGroupRef {
                    group: *gid,
                    persist_id: PersistId(0),
                    replace: false,
                    removed: false,
                    records: &[],
                })
                .collect();
            self.write_internal_reloc_batch(FLAG_RELOCATION, commit_refs)?;
        }
        let head = self.head_seq;
        for (gid, frames) in &frames_by_group {
            let bytes = frames.iter().fold(0u64, |acc, f| acc.saturating_add(f.len() as u64));
            self.note_group_written(*gid, true, first_seq[gid], bytes);
            self.group_max_seg.insert(*gid, head);
        }
        self.gc_relocated_groups += frames_by_group.len() as u64;
        Ok(())
    }

    fn write_slices_and_sync(&mut self, slices: &[IoSlice<'_>]) -> io::Result<usize> {
        if self.corrupt_head {
            return Err(io::Error::other("wal head dirty after failed write"));
        }
        let total_len: usize = slices.iter().map(|s| s.len()).sum();
        match self.backend.write_batch_and_sync(&self.head_file, self.head_offset, slices) {
            Ok(n) => Ok(n),
            Err(e) => {
                if vectored::write_zeros_at(&self.head_file, self.head_offset, total_len).is_err() {
                    self.corrupt_head = true;
                }
                Err(e)
            }
        }
    }

    fn write_internal_reloc_batch(&mut self, flags: u16, refs: Vec<BatchGroupRef<'_>>) -> io::Result<u64> {
        let bid = self.next_internal_batch;
        self.next_internal_batch += 1;
        let enc = EncodedBatch::encode(ShardId(u32::MAX), bid, flags, refs)?;
        if self.head_offset > 0 && self.head_offset + (enc.aligned_len() as u64) > self.cfg.segment_size {
            self.rotate_segment(self.cfg.segment_size.max(enc.aligned_len() as u64))?;
        }
        let slices = enc.io_slices();
        let written = self.write_slices_and_sync(&slices)?;
        self.head_offset += written as u64;
        self.gc_relocated_batches += 1;
        Ok(self.head_seq)
    }

    fn rotate_segment(&mut self, min_size: u64) -> io::Result<()> {
        let next_seq = self.head_seq + 1;
        let file = create_preallocated_segment(&self.cfg.dir, next_seq, min_size)?;
        if let Err(err) = self.backend.register_segment(&file) {
            drop(file);
            let _ = fs::remove_file(self.cfg.dir.join(segment_file_name(next_seq)));
            let _ = sync_dir(&self.cfg.dir);
            return Err(err);
        }
        self.head_seq = next_seq;
        self.head_file = file;
        self.head_offset = 0;
        self.segments.push_back(next_seq);
        self.segments_created += 1;
        Ok(())
    }
}
