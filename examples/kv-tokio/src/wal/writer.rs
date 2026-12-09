//! Single-owner segmented WAL state machine (`WalWriter`, `WalConfig`, `WalMetrics`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, IoSlice};
use std::path::PathBuf;

use quepaxa::{Frame, PersistId};
use quepaxa_multi::{GroupId, PersistBatch, ShardId};

use super::format::{
    BatchGroupRef, EncodedBatch, FLAG_INTERNAL, FLAG_RELOC_PARTIAL, FLAG_RELOCATION, GROUP_SUBHEADER_LEN,
    SECTOR_SIZE, WalRecovery, segment_file_name,
};
use super::recovery::{create_dir_durably, create_preallocated_segment, scan_segment_for_groups, sync_dir};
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
    seg_pin_counts: BTreeMap<u64, usize>,
    tombstones: BTreeSet<GroupId>,
    next_internal_batch: u64,
    batches_submitted: u64,
    segments_created: u64,
    segments_deleted: u64,
    gc_relocated_groups: u64,
    gc_relocated_batches: u64,
    gc_failures: u64,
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
        let mut seg_pin_counts: BTreeMap<u64, usize> = BTreeMap::new();
        for &seq in rec.group_pins.values() {
            *seg_pin_counts.entry(seq).or_insert(0) += 1;
        }

        let mut segments: VecDeque<u64> = rec.segment_seqs.iter().copied().collect();
        let mut segments_created = 0u64;
        let (head_seq, head_file, head_offset) = if let Some(&last_seq) = segments.back() {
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
            (seq, file, 0u64)
        };

        backend.register_segment(&head_file)?;
        Ok(Self {
            cfg,
            backend,
            head_seq,
            head_file,
            head_offset,
            segments,
            group_pins: rec.group_pins.clone(),
            group_max_seg: rec.group_max_seg.clone(),
            seg_pin_counts,
            tombstones: rec.tombstones.clone(),
            next_internal_batch: 1,
            batches_submitted: 0,
            segments_created,
            segments_deleted: 0,
            gc_relocated_groups: 0,
            gc_relocated_batches: 0,
            gc_failures: 0,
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
                    replace: g.replace,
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
        let written = self.backend.write_batch_and_sync(&self.head_file, self.head_offset, &slices)?;
        self.head_offset += written as u64;
        self.batches_submitted += batches.len() as u64;

        let seg = self.head_seq;
        for (_, batch) in batches {
            for g in &batch.groups {
                self.note_group_written(g.group, g.replace, seg);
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
        let written = self.backend.write_batch_and_sync(&self.head_file, self.head_offset, &slices)?;
        self.head_offset += written as u64;
        if let Some(old_seq) = self.group_pins.remove(&group) {
            self.decrement_pin(old_seq);
        }
        self.group_max_seg.remove(&group);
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
                self.relocate_pinned_groups(&pinned)?;
            }
            let _ = self.segments.pop_front();
            self.seg_pin_counts.remove(&oldest_seq);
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

    fn note_group_written(&mut self, group: GroupId, replace: bool, seg: u64) {
        if replace {
            if let Some(old) = self.group_pins.insert(group, seg) {
                if old != seg {
                    self.decrement_pin(old);
                    *self.seg_pin_counts.entry(seg).or_insert(0) += 1;
                }
            } else {
                *self.seg_pin_counts.entry(seg).or_insert(0) += 1;
            }
        } else if let std::collections::btree_map::Entry::Vacant(e) = self.group_pins.entry(group) {
            e.insert(seg);
            *self.seg_pin_counts.entry(seg).or_insert(0) += 1;
        }
        self.group_max_seg.insert(group, seg);
    }

    fn decrement_pin(&mut self, seg: u64) {
        if let Some(cnt) = self.seg_pin_counts.get_mut(&seg) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.seg_pin_counts.remove(&seg);
            }
        }
    }

    pub(crate) fn relocate_pinned_groups(&mut self, pinned: &BTreeSet<GroupId>) -> io::Result<()> {
        let max_seg =
            pinned.iter().filter_map(|g| self.group_max_seg.get(g).copied()).max().unwrap_or(self.head_seq);
        let mut accum: BTreeMap<GroupId, Vec<bytes::Bytes>> = BTreeMap::new();
        let mut pending_reloc: BTreeMap<GroupId, Vec<bytes::Bytes>> = BTreeMap::new();
        for &seq in &self.segments {
            if seq > max_seg {
                break;
            }
            scan_segment_for_groups(
                &self.cfg.dir.join(segment_file_name(seq)),
                pinned,
                &mut accum,
                &mut pending_reloc,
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
        let max_reloc_bytes = (self.cfg.segment_size / 2).clamp(4096, 8 * 1024 * 1024) as usize;
        let mut chunks: Vec<Vec<(usize, bool, usize, usize)>> = Vec::new();
        let mut cur_refs: Vec<(usize, bool, usize, usize)> = Vec::new();
        let mut cur_bytes = 0usize;
        for (g_idx, (_, recs)) in frames_by_group.iter().enumerate() {
            let (mut rec_start, mut first) = (0usize, true);
            while rec_start < recs.len() {
                let (mut rec_end, mut est) = (rec_start, GROUP_SUBHEADER_LEN);
                while rec_end < recs.len() {
                    let rec_sz = 4usize.saturating_add(recs[rec_end].len());
                    if rec_end > rec_start && cur_bytes + est + rec_sz > max_reloc_bytes {
                        break;
                    }
                    if rec_end == rec_start
                        && !cur_refs.is_empty()
                        && cur_bytes + est + rec_sz > max_reloc_bytes
                    {
                        chunks.push(std::mem::take(&mut cur_refs));
                        cur_bytes = 0;
                    }
                    est = est.saturating_add(rec_sz);
                    rec_end += 1;
                    if cur_bytes + est >= max_reloc_bytes {
                        break;
                    }
                }
                cur_refs.push((g_idx, first, rec_start, rec_end));
                cur_bytes = cur_bytes.saturating_add(est);
                first = false;
                rec_start = rec_end;
                if cur_bytes >= max_reloc_bytes {
                    chunks.push(std::mem::take(&mut cur_refs));
                    cur_bytes = 0;
                }
            }
        }
        if !cur_refs.is_empty() {
            chunks.push(cur_refs);
        }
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
        for (gid, _) in &frames_by_group {
            self.note_group_written(*gid, true, first_seq[gid]);
            self.group_max_seg.insert(*gid, head);
        }
        self.gc_relocated_groups += frames_by_group.len() as u64;
        Ok(())
    }

    fn write_internal_reloc_batch(&mut self, flags: u16, refs: Vec<BatchGroupRef<'_>>) -> io::Result<u64> {
        let bid = self.next_internal_batch;
        self.next_internal_batch += 1;
        let enc = EncodedBatch::encode(ShardId(u32::MAX), bid, flags, refs)?;
        if self.head_offset > 0 && self.head_offset + (enc.aligned_len() as u64) > self.cfg.segment_size {
            self.rotate_segment(self.cfg.segment_size.max(enc.aligned_len() as u64))?;
        }
        let slices = enc.io_slices();
        let written = self.backend.write_batch_and_sync(&self.head_file, self.head_offset, &slices)?;
        self.head_offset += written as u64;
        self.gc_relocated_batches += 1;
        Ok(self.head_seq)
    }

    fn rotate_segment(&mut self, min_size: u64) -> io::Result<()> {
        let next_seq = self.head_seq + 1;
        let file = create_preallocated_segment(&self.cfg.dir, next_seq, min_size)?;
        self.backend.register_segment(&file)?;
        self.head_seq = next_seq;
        self.head_file = file;
        self.head_offset = 0;
        self.segments.push_back(next_seq);
        self.segments_created += 1;
        Ok(())
    }
}
