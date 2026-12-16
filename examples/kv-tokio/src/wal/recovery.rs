//! Multi-segment WAL directory recovery and pinned-group scanning.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::Path;

use bytes::Bytes;
use quepaxa::Frame;
use quepaxa_multi::GroupId;

use super::format::{
    FLAG_INTERNAL, FLAG_RELOC_PARTIAL, FLAG_RELOCATION, GROUP_SUBHEADER_LEN, WalRecovery, parse_segment_seq,
    scan_segment_bytes_with_tail, segment_file_name,
};
pub(crate) use super::fsutil::sync_dir;
use super::tombstones::load_tombstones;

/// Scans all `wal-<seq:016>.seg` files in `dir` in ascending sequence order.
///
/// # Errors
///
/// Returns [`io::Error`] on directory read failures or non-tail WAL checksum corruption.
pub fn recover_dir(dir: &Path) -> io::Result<WalRecovery> {
    let mut segs = Vec::new();
    match fs::read_dir(dir) {
        Ok(entries) => {
            for ent in entries {
                let ent = ent?;
                let name = ent.file_name();
                if let Some(seq) = name.to_str().and_then(parse_segment_seq) {
                    segs.push(seq);
                }
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(WalRecovery::default()),
        Err(e) => return Err(e),
    }
    segs.sort_unstable();
    let tombstones = load_tombstones(dir)?;
    let mut rec = WalRecovery {
        tombstones,
        next_segment_seq: segs.last().map_or(0, |s| s + 1),
        segment_seqs: segs.clone(),
        ..WalRecovery::default()
    };

    let mut pending_reloc: BTreeMap<GroupId, (u64, Vec<Bytes>)> = BTreeMap::new();
    for (idx, &seq) in segs.iter().enumerate() {
        let bytes = fs::read(dir.join(segment_file_name(seq)))?;
        let is_tail = idx + 1 == segs.len();
        let (batches, valid_offset, zero_run) = scan_segment_bytes_with_tail(&bytes, is_tail)?;
        if is_tail {
            rec.tail_valid_offset = valid_offset as u64;
            rec.tail_dirty_end = zero_run as u64;
        }
        for batch in batches {
            rec.recovered_batches += 1;
            if batch.flags & (FLAG_RELOCATION | FLAG_INTERNAL) == 0 {
                rec.max_batch_per_shard
                    .entry(batch.shard_id)
                    .and_modify(|m| *m = (*m).max(batch.batch_id))
                    .or_insert(batch.batch_id);
            }
            let is_reloc_partial = batch.flags & FLAG_RELOC_PARTIAL != 0;
            let is_reloc = batch.flags & FLAG_RELOCATION != 0;
            for g in batch.groups {
                if g.removed {
                    pending_reloc.remove(&g.group);
                    rec.groups.remove(&g.group);
                    rec.tombstones.insert(g.group);
                    rec.group_pins.remove(&g.group);
                    rec.group_max_seg.remove(&g.group);
                    continue;
                }
                if rec.tombstones.contains(&g.group) {
                    continue;
                }
                if is_reloc_partial {
                    if g.replace {
                        pending_reloc.insert(g.group, (seq, g.records));
                    } else if let Some((_, staged)) = pending_reloc.get_mut(&g.group) {
                        staged.extend(g.records);
                    }
                    continue;
                }
                if is_reloc {
                    if g.replace {
                        pending_reloc.remove(&g.group);
                        rec.groups.insert(g.group, g.records);
                        rec.group_pins.insert(g.group, seq);
                        rec.group_max_seg.insert(g.group, seq);
                    } else if let Some((first_seq, mut staged)) = pending_reloc.remove(&g.group) {
                        staged.extend(g.records);
                        rec.groups.insert(g.group, staged);
                        rec.group_pins.insert(g.group, first_seq);
                        rec.group_max_seg.insert(g.group, seq);
                    }
                    continue;
                }
                if g.replace {
                    rec.groups.insert(g.group, g.records);
                    rec.group_pins.insert(g.group, seq);
                } else {
                    rec.groups.entry(g.group).or_default().extend(g.records);
                    rec.group_pins.entry(g.group).or_insert(seq);
                }
                rec.group_max_seg.insert(g.group, seq);
            }
        }
    }
    Ok(rec)
}

/// Scans a single segment file for live records belonging to any group in `targets`.
pub(crate) fn scan_segment_for_groups(
    path: &Path,
    targets: &BTreeSet<GroupId>,
    accum: &mut BTreeMap<GroupId, Vec<Bytes>>,
    pending_reloc: &mut BTreeMap<GroupId, Vec<Bytes>>,
    is_tail: bool,
) -> io::Result<()> {
    let bytes = fs::read(path)?;
    let (batches, _, _) = scan_segment_bytes_with_tail(&bytes, is_tail)?;
    for batch in batches {
        let is_reloc_partial = batch.flags & FLAG_RELOC_PARTIAL != 0;
        let is_reloc = batch.flags & FLAG_RELOCATION != 0;
        for g in batch.groups {
            if !targets.contains(&g.group) {
                continue;
            }
            if g.removed {
                pending_reloc.remove(&g.group);
                accum.remove(&g.group);
            } else if is_reloc_partial {
                if g.replace {
                    pending_reloc.insert(g.group, g.records);
                } else if let Some(staged) = pending_reloc.get_mut(&g.group) {
                    staged.extend(g.records);
                }
            } else if is_reloc {
                if g.replace {
                    pending_reloc.remove(&g.group);
                    accum.insert(g.group, g.records);
                } else if let Some(mut staged) = pending_reloc.remove(&g.group) {
                    staged.extend(g.records);
                    accum.insert(g.group, staged);
                }
            } else if g.replace {
                accum.insert(g.group, g.records);
            } else {
                accum.entry(g.group).or_default().extend(g.records);
            }
        }
    }
    Ok(())
}

pub(super) fn create_preallocated_segment(dir: &Path, seq: u64, size: u64) -> io::Result<File> {
    let final_path = dir.join(segment_file_name(seq));
    if final_path.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("WAL segment {} already exists", final_path.display()),
        ));
    }
    let tmp_path = dir.join(format!("seg-{seq:016}.tmp"));
    let _ = fs::remove_file(&tmp_path);
    let mut renamed = false;
    let res = (|| -> io::Result<File> {
        let file = OpenOptions::new().create_new(true).read(true).write(true).open(&tmp_path)?;
        file.set_len(size)?;
        file.sync_all()?;
        fs::rename(&tmp_path, &final_path)?;
        renamed = true;
        sync_dir(dir)?;
        Ok(file)
    })();
    if res.is_err() {
        if renamed {
            let _ = fs::remove_file(&final_path);
        } else {
            let _ = fs::remove_file(&tmp_path);
        }
    }
    res
}

pub(super) fn cleanup_stale_tmp_files(dir: &Path) -> io::Result<()> {
    let mut removed_any = false;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("tmp")
            && entry.file_type().is_ok_and(|ft| ft.is_file())
        {
            match fs::remove_file(&path) {
                Ok(()) => removed_any = true,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
    }
    if removed_any {
        sync_dir(dir)?;
    }
    Ok(())
}

/// Zero-fills and `fdatasync`s a failed WAL write region before reusing the tail offset.
pub(crate) fn scrub_failed_write(file: &File, offset: u64, len: usize) -> io::Result<()> {
    super::vectored::write_zeros_at(file, offset, len)
}

/// Splits pinned group frames into size-bounded relocation batch slices.
pub(crate) fn chunk_reloc_groups(
    frames_by_group: &[(GroupId, Vec<Frame>)],
    max_reloc_bytes: usize,
) -> Vec<Vec<(usize, bool, usize, usize)>> {
    let mut chunks = Vec::new();
    let mut cur_refs = Vec::new();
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
                if rec_end == rec_start && !cur_refs.is_empty() && cur_bytes + est + rec_sz > max_reloc_bytes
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
    chunks
}

/// Soft byte cap per relocation batch for a segment size.
pub(crate) fn max_reloc_batch_bytes(segment_size: u64) -> u64 {
    (segment_size / 2).clamp(4096, 8 * 1024 * 1024)
}

/// Returns whether relocating `pinned` out of the oldest segment can reduce live segments
/// rather than causing `O(N^2)` relocation churn for an uncompacted large group.
pub(crate) fn should_relocate_pinned(
    segments: &VecDeque<u64>,
    group_pins: &BTreeMap<GroupId, u64>,
    group_live_bytes: &BTreeMap<GroupId, u64>,
    pinned: &BTreeSet<GroupId>,
    segment_size: u64,
    head_seq: u64,
) -> bool {
    let max_reloc_bytes = max_reloc_batch_bytes(segment_size);
    let pinned_bytes =
        pinned.iter().fold(0u64, |acc, g| acc.saturating_add(group_live_bytes.get(g).copied().unwrap_or(0)));
    if pinned_bytes < max_reloc_bytes {
        return true;
    }
    let next_other_pin =
        group_pins.iter().filter(|(g, _)| !pinned.contains(g)).map(|(_, &seq)| seq).min().unwrap_or(head_seq);
    let stop_seq = next_other_pin.min(head_seq);
    let reclaimable = segments.iter().take_while(|&&seq| seq < stop_seq).count();
    let reloc_segs = usize::try_from(pinned_bytes.div_ceil(max_reloc_bytes)).unwrap_or(usize::MAX);
    reloc_segs < reclaimable
}
