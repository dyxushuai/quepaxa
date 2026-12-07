//! On-disk segmented group-commit WAL wire format and sector-512 torn-tail scanner.
//!
//! Layout of each batch inside `wal-<seq:016>.seg`:
//! - 40-byte little-endian batch header (`magic = b"QWAL"`, `version = 1`, `flags`,
//!   `shard_id: u32`, `batch_id: u64`, `group_count: u32`, `payload_len: u32`, `reserved: u32`,
//!   `header_crc32c: u32`, `payload_crc32c: u32`).
//! - `group_count` group blocks, each starting with a 24-byte little-endian subheader
//!   (`group_id: u64`, `persist_id: u64`, `replace: u8`, `removed: u8`, `reserved: u16`,
//!   `record_count: u32`), followed by `record_count` length-prefixed frames
//!   (`[len: u32 LE][frame bytes]`).
//! - Zero-padded to a 512-byte [`SECTOR_SIZE`] boundary so every batch begins on a distinct
//!   hardware sector.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, IoSlice};
use std::path::Path;

use bytes::Bytes;
use quepaxa::{Frame, PersistId};
use quepaxa_multi::{GroupId, ShardId};

/// Magic bytes identifying a batch header.
pub const WAL_MAGIC: [u8; 4] = *b"QWAL";
/// Current on-disk WAL batch format version.
pub const WAL_VERSION: u16 = 1;
/// Fixed batch header size in bytes.
pub const BATCH_HEADER_LEN: usize = 40;
/// Fixed per-group subheader size in bytes.
pub const GROUP_SUBHEADER_LEN: usize = 24;
/// Disk sector size used for batch alignment and torn-tail zero-run detection.
pub const SECTOR_SIZE: usize = 512;
/// Batch flag indicating live records relocated from an older segment by WAL GC.
pub const FLAG_RELOCATION: u16 = 1 << 0;
/// Batch flag indicating an internal WAL metadata marker (e.g. group removal tombstone).
pub const FLAG_INTERNAL: u16 = 1 << 1;

const ZERO_SECTOR: [u8; SECTOR_SIZE] = [0u8; SECTOR_SIZE];

/// Formats the canonical segment file name (`wal-0000000000000000.seg`).
#[must_use]
pub fn segment_file_name(seq: u64) -> String {
    format!("wal-{seq:016}.seg")
}

/// Parses a segment sequence number from a canonical `wal-<seq:016>.seg` file name.
#[must_use]
pub fn parse_segment_seq(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("wal-")?.strip_suffix(".seg")?;
    if rest.len() != 16 || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

/// Borrowed group entry serialized into a WAL batch without copying frame payloads.
#[derive(Debug, Clone, Copy)]
pub struct BatchGroupRef<'a> {
    /// Logical consensus group identifier.
    pub group: GroupId,
    /// Replica-local durability sequence id (`0` for tombstones/relocation).
    pub persist_id: PersistId,
    /// Whether this batch replaces earlier durable state for `group`.
    pub replace: bool,
    /// Whether this entry records permanent removal of `group`.
    pub removed: bool,
    /// Zero-copy `quepaxa::Frame` slices to persist for `group`.
    pub records: &'a [Frame],
}

/// Pre-encoded batch metadata ready for zero-copy vectored disk writes.
#[derive(Debug)]
pub struct EncodedBatch<'a> {
    header: [u8; BATCH_HEADER_LEN],
    subheaders: Vec<[u8; GROUP_SUBHEADER_LEN]>,
    record_lens: Vec<[u8; 4]>,
    groups: Vec<BatchGroupRef<'a>>,
    padding_len: usize,
    total_aligned_len: usize,
}

impl<'a> EncodedBatch<'a> {
    /// Builds zero-copy serialization metadata and CRC-32C checksums for a batch.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if total payload or record count overflows `u32`.
    pub fn encode(
        shard_id: ShardId,
        batch_id: u64,
        flags: u16,
        groups: Vec<BatchGroupRef<'a>>,
    ) -> io::Result<Self> {
        let group_count = u32::try_from(groups.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many groups in WAL batch"))?;
        let mut subheaders = Vec::with_capacity(groups.len());
        let total_records: usize = groups.iter().map(|g| g.records.len()).sum();
        let mut record_lens = Vec::with_capacity(total_records);
        let mut payload_len: usize = 0;
        let mut payload_crc: u32 = 0;

        for g in &groups {
            let rec_count = u32::try_from(g.records.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many records for group"))?;
            let mut sub = [0u8; GROUP_SUBHEADER_LEN];
            sub[0..8].copy_from_slice(&g.group.0.to_le_bytes());
            sub[8..16].copy_from_slice(&g.persist_id.0.to_le_bytes());
            sub[16] = u8::from(g.replace);
            sub[17] = u8::from(g.removed);
            sub[20..24].copy_from_slice(&rec_count.to_le_bytes());
            payload_crc = crc32c::crc32c_append(payload_crc, &sub);
            payload_len = payload_len
                .checked_add(GROUP_SUBHEADER_LEN)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL payload size overflow"))?;
            subheaders.push(sub);

            for rec in g.records {
                let rlen = u32::try_from(rec.len())
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "record exceeds u32::MAX"))?;
                let len_le = rlen.to_le_bytes();
                payload_crc = crc32c::crc32c_append(payload_crc, &len_le);
                if !rec.head().is_empty() {
                    payload_crc = crc32c::crc32c_append(payload_crc, rec.head());
                }
                if !rec.tail().is_empty() {
                    payload_crc = crc32c::crc32c_append(payload_crc, rec.tail());
                }
                payload_len = payload_len.checked_add(4 + rec.len()).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "WAL payload size overflow")
                })?;
                record_lens.push(len_le);
            }
        }

        let payload_len_u32 = u32::try_from(payload_len)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL batch exceeds u32::MAX"))?;
        let mut header = [0u8; BATCH_HEADER_LEN];
        header[0..4].copy_from_slice(&WAL_MAGIC);
        header[4..6].copy_from_slice(&WAL_VERSION.to_le_bytes());
        header[6..8].copy_from_slice(&flags.to_le_bytes());
        header[8..12].copy_from_slice(&shard_id.0.to_le_bytes());
        header[12..20].copy_from_slice(&batch_id.to_le_bytes());
        header[20..24].copy_from_slice(&group_count.to_le_bytes());
        header[24..28].copy_from_slice(&payload_len_u32.to_le_bytes());
        let header_crc = crc32c::crc32c(&header[0..32]);
        header[32..36].copy_from_slice(&header_crc.to_le_bytes());
        header[36..40].copy_from_slice(&payload_crc.to_le_bytes());

        let raw_len = BATCH_HEADER_LEN + payload_len;
        let total_aligned_len = raw_len.next_multiple_of(SECTOR_SIZE);
        let padding_len = total_aligned_len - raw_len;

        Ok(Self { header, subheaders, record_lens, groups, padding_len, total_aligned_len })
    }

    /// Returns the total aligned on-disk byte footprint of this batch (multiple of 512 bytes).
    #[must_use]
    pub fn aligned_len(&self) -> usize {
        self.total_aligned_len
    }

    /// Collects zero-copy [`IoSlice`] references over the header, subheaders, lengths, frame
    /// payloads, and trailing sector padding.
    #[must_use]
    pub fn io_slices(&self) -> Vec<IoSlice<'_>> {
        let cap = 2 + self.subheaders.len() + self.record_lens.len() * 3;
        let mut out = Vec::with_capacity(cap);
        out.push(IoSlice::new(&self.header));
        let mut len_idx = 0usize;
        for (sub, g) in self.subheaders.iter().zip(&self.groups) {
            out.push(IoSlice::new(sub));
            for rec in g.records {
                out.push(IoSlice::new(&self.record_lens[len_idx]));
                len_idx += 1;
                if !rec.head().is_empty() {
                    out.push(IoSlice::new(rec.head()));
                }
                if !rec.tail().is_empty() {
                    out.push(IoSlice::new(rec.tail()));
                }
            }
        }
        if self.padding_len > 0 {
            out.push(IoSlice::new(&ZERO_SECTOR[..self.padding_len]));
        }
        out
    }
}

/// Decoded WAL state produced by scanning all surviving segments in order.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WalRecovery {
    /// Durable records recovered per live [`GroupId`] in exact replay order.
    pub groups: BTreeMap<GroupId, Vec<Bytes>>,
    /// Highest non-relocation batch id recovered per [`ShardId`].
    pub max_batch_per_shard: BTreeMap<ShardId, u64>,
    /// Groups marked permanently removed by a `removed = 1` marker in surviving segments.
    pub tombstones: BTreeSet<GroupId>,
    /// Segment sequence number to assign next if rotating beyond recovered segments.
    pub next_segment_seq: u64,
    /// Earliest segment sequence still pinning each live group.
    pub group_pins: BTreeMap<GroupId, u64>,
    /// Latest segment sequence containing records for each live group.
    pub group_max_seg: BTreeMap<GroupId, u64>,
    /// Ordered list of segment sequences present on disk.
    pub segment_seqs: Vec<u64>,
    /// Valid byte offset at the end of the newest (tail) segment.
    pub tail_valid_offset: u64,
    /// Highest non-zero byte offset observed in the newest segment (exceeds `tail_valid_offset`
    /// if a torn tail was stripped).
    pub tail_dirty_end: u64,
    /// Total valid batches replayed across all segments.
    pub recovered_batches: u64,
}

#[derive(Debug)]
pub(crate) struct ScannedBatch {
    pub flags: u16,
    pub shard_id: ShardId,
    pub batch_id: u64,
    pub groups: Vec<ScannedGroup>,
}

#[derive(Debug)]
pub(crate) struct ScannedGroup {
    pub group: GroupId,
    pub replace: bool,
    pub removed: bool,
    pub records: Vec<Bytes>,
}

fn u16_at(b: &[u8], at: usize) -> u16 {
    let mut arr = [0u8; 2];
    arr.copy_from_slice(&b[at..at + 2]);
    u16::from_le_bytes(arr)
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    let mut arr = [0u8; 4];
    arr.copy_from_slice(&b[at..at + 4]);
    u32::from_le_bytes(arr)
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    let mut arr = [0u8; 8];
    arr.copy_from_slice(&b[at..at + 8]);
    u64::from_le_bytes(arr)
}

/// Scans a single WAL segment buffer, stopping cleanly at pre-allocated zero space or a
/// sector-512 torn tail, and failing with [`io::ErrorKind::InvalidData`] on mid-log corruption.
pub(crate) fn scan_segment_bytes(bytes: &[u8]) -> io::Result<(Vec<ScannedBatch>, usize, usize)> {
    let zero_run = bytes.iter().rposition(|&b| b != 0).map_or(0, |last| last + 1);
    let mut batches = Vec::new();
    let mut pos = 0usize;

    while pos < bytes.len() {
        let rest = &bytes[pos..];
        if rest.len() < BATCH_HEADER_LEN {
            break;
        }
        if rest[0..4] == [0; 4] && zero_run <= pos {
            break;
        }
        let corrupt =
            || io::Error::new(io::ErrorKind::InvalidData, format!("WAL segment corrupt at byte {pos}"));

        let magic_ok = rest[0..4] == WAL_MAGIC;
        let version_ok = u16_at(rest, 4) == WAL_VERSION;
        let hdr_crc_ok = crc32c::crc32c(&rest[0..32]) == u32_at(rest, 32);
        if !magic_ok || !version_ok || !hdr_crc_ok {
            if zero_run < pos + BATCH_HEADER_LEN {
                break;
            }
            return Err(corrupt());
        }

        let flags = u16_at(rest, 6);
        let shard_id = ShardId(u32_at(rest, 8));
        let batch_id = u64_at(rest, 12);
        let group_count = u32_at(rest, 20) as usize;
        let payload_len = u32_at(rest, 24) as usize;
        let payload_crc = u32_at(rest, 36);

        let Some(end) = BATCH_HEADER_LEN.checked_add(payload_len) else {
            return Err(corrupt());
        };
        let Some(payload) = rest.get(BATCH_HEADER_LEN..end) else {
            break;
        };
        if crc32c::crc32c(payload) != payload_crc {
            if zero_run < pos + end {
                break;
            }
            return Err(corrupt());
        }

        let groups = decode_payload(payload, group_count).ok_or_else(corrupt)?;
        batches.push(ScannedBatch { flags, shard_id, batch_id, groups });

        let aligned_end = end.next_multiple_of(SECTOR_SIZE);
        if pos.saturating_add(aligned_end) >= bytes.len() {
            pos = bytes.len().min(pos + aligned_end);
            break;
        }
        pos += aligned_end;
    }

    Ok((batches, pos, zero_run))
}

fn decode_payload(payload: &[u8], group_count: usize) -> Option<Vec<ScannedGroup>> {
    let mut pos = 0usize;
    let mut groups = Vec::with_capacity(group_count.min(1024));
    for _ in 0..group_count {
        let sub = payload.get(pos..pos.checked_add(GROUP_SUBHEADER_LEN)?)?;
        pos += GROUP_SUBHEADER_LEN;
        let group = GroupId(u64_at(sub, 0));
        let replace = sub[16] != 0;
        let removed = sub[17] != 0;
        let rec_count = u32_at(sub, 20) as usize;
        let mut records = Vec::with_capacity(rec_count.min(4096));
        for _ in 0..rec_count {
            let len_bytes = payload.get(pos..pos.checked_add(4)?)?;
            pos += 4;
            let rlen = u32_at(len_bytes, 0) as usize;
            let rec = payload.get(pos..pos.checked_add(rlen)?)?;
            pos += rlen;
            records.push(Bytes::copy_from_slice(rec));
        }
        groups.push(ScannedGroup { group, replace, removed, records });
    }
    if pos != payload.len() {
        return None;
    }
    Some(groups)
}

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
    let mut rec = WalRecovery {
        next_segment_seq: segs.last().map_or(0, |s| s + 1),
        segment_seqs: segs.clone(),
        ..WalRecovery::default()
    };

    for (idx, &seq) in segs.iter().enumerate() {
        let bytes = fs::read(dir.join(segment_file_name(seq)))?;
        let (batches, valid_offset, zero_run) = scan_segment_bytes(&bytes)?;
        if idx + 1 == segs.len() {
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
            for g in batch.groups {
                if g.removed {
                    rec.groups.remove(&g.group);
                    rec.tombstones.insert(g.group);
                    rec.group_pins.remove(&g.group);
                    rec.group_max_seg.remove(&g.group);
                    continue;
                }
                rec.tombstones.remove(&g.group);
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
) -> io::Result<()> {
    let bytes = fs::read(path)?;
    let (batches, _, _) = scan_segment_bytes(&bytes)?;
    for batch in batches {
        for g in batch.groups {
            if !targets.contains(&g.group) {
                continue;
            }
            if g.removed {
                accum.remove(&g.group);
            } else if g.replace {
                accum.insert(g.group, g.records);
            } else {
                accum.entry(g.group).or_default().extend(g.records);
            }
        }
    }
    Ok(())
}
