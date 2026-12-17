//! On-disk segmented group-commit WAL wire format (`QWAL v1`) with sector-tagged physical framing.
//!
//! Layout of each physical commit inside `wal-<seq:016>.seg`:
//! - Every 512-byte [`SECTOR_SIZE`] sector begins with an 8-byte non-zero sector prefix
//!   (`SECTOR_MAGIC = b"QWS1"`, `sector_idx: u32 LE`), leaving 504 payload bytes per sector.
//!   Because every written sector carries a non-zero prefix, an unwritten pre-allocated
//!   all-zero sector is strictly distinguishable from arbitrary all-zero user payloads.
//! - The logical byte stream formed by concatenating bytes `8..512` of sectors `0..K` holds:
//!   - 40-byte little-endian commit header (`magic = b"QWAL"`, `version = 1`, `flags`,
//!     `shard_id: u32`, `batch_id: u64`, `group_count: u32`, `payload_len: u32`, `reserved: u32`,
//!     `header_crc32c: u32`, `payload_crc32c: u32`).
//!   - When `FLAG_COALESCED` is clear: `group_count` group blocks, each starting with a 24-byte
//!     little-endian subheader (`group_id: u64`, `persist_id: u64`, `replace: u8`, `removed: u8`,
//!     `reserved: u16`, `record_count: u32`), followed by `record_count` length-prefixed frames
//!     (`[len: u32 LE][frame bytes]`).
//!   - When `FLAG_COALESCED` is set: `group_count` shard sub-batches from one physical group
//!     commit, each starting with a 20-byte header (`shard_id: u32`, `batch_id: u64`,
//!     `sub_flags: u16`, `reserved: u16`, `group_count: u32`) followed by its group blocks.
//!   - 4-byte non-zero trailer `b"LAWQ"`, zero-padded to the end of the final 504-byte sector body.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, IoSlice};

use bytes::Bytes;
use quepaxa::{Frame, PersistId};
use quepaxa_multi::{GroupId, PersistBatch, ShardId};

pub use super::recovery::recover_dir;
pub(crate) use super::scan::scan_segment_bytes_with_tail;

/// Magic bytes identifying a batch header.
pub const WAL_MAGIC: [u8; 4] = *b"QWAL";
/// Non-zero 4-byte prefix starting every written 512-byte WAL sector.
pub const SECTOR_MAGIC: [u8; 4] = *b"QWS1";
/// Fixed per-sector header size (`SECTOR_MAGIC` + `sector_idx: u32 LE`).
pub const SECTOR_HEADER_LEN: usize = 8;
/// Logical commit payload bytes carried inside each 512-byte sector.
pub const SECTOR_PAYLOAD_LEN: usize = SECTOR_SIZE - SECTOR_HEADER_LEN;
/// Current on-disk WAL batch format version.
pub const WAL_VERSION: u16 = 1;
/// Fixed batch header size in bytes.
pub const BATCH_HEADER_LEN: usize = 40;
/// Non-zero 4-byte batch trailer immediately after `payload` (before sector padding).
pub const WAL_TRAILER: [u8; 4] = *b"LAWQ";
/// Fixed batch trailer size in bytes.
pub const BATCH_TRAILER_LEN: usize = 4;
/// Fixed per-shard sub-batch header size inside a `FLAG_COALESCED` physical commit.
pub const SUB_BATCH_HEADER_LEN: usize = 20;
/// Fixed per-group subheader size in bytes.
pub const GROUP_SUBHEADER_LEN: usize = 24;
/// Disk sector size used for physical commit alignment and torn-tail detection.
pub const SECTOR_SIZE: usize = 512;
/// Batch flag indicating live records relocated from an older segment by WAL GC.
pub const FLAG_RELOCATION: u16 = 1 << 0;
/// Batch flag indicating an internal WAL metadata marker (e.g. group removal tombstone).
pub const FLAG_INTERNAL: u16 = 1 << 1;
/// Batch flag marking an uncommitted chunk of a multi-batch WAL GC relocation.
pub const FLAG_RELOC_PARTIAL: u16 = 1 << 2;
/// Batch flag indicating a coalesced physical commit carrying multiple shard sub-batches.
pub const FLAG_COALESCED: u16 = 1 << 3;
/// Bitmask of all defined `QWAL` v1 batch header flags.
pub const WAL_KNOWN_FLAGS: u16 = FLAG_RELOCATION | FLAG_INTERNAL | FLAG_RELOC_PARTIAL | FLAG_COALESCED;

pub(crate) const ZERO_SECTOR: [u8; SECTOR_SIZE] = [0u8; SECTOR_SIZE];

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

/// One shard sub-batch included in a coalesced physical commit (`FLAG_COALESCED`).
#[derive(Debug)]
pub struct CoalescedSubBatch<'a> {
    /// Owning shard identifier.
    pub shard_id: ShardId,
    /// Shard-local monotonic batch identifier.
    pub batch_id: u64,
    /// Sub-batch flags (must not include `FLAG_COALESCED`).
    pub flags: u16,
    /// Group writes carried by this shard batch.
    pub groups: Vec<BatchGroupRef<'a>>,
}

/// Pre-encoded physical commit metadata ready for zero-copy sector-tagged vectored disk writes.
#[derive(Debug)]
pub struct EncodedBatch<'a> {
    sector_headers: Vec<[u8; SECTOR_HEADER_LEN]>,
    header: [u8; BATCH_HEADER_LEN],
    sub_batch_headers: Vec<([u8; SUB_BATCH_HEADER_LEN], usize)>,
    subheaders: Vec<[u8; GROUP_SUBHEADER_LEN]>,
    record_lens: Vec<[u8; 4]>,
    groups: Vec<BatchGroupRef<'a>>,
    padding_len: usize,
    total_aligned_len: usize,
}

fn encode_group_refs<'a>(
    groups: &[BatchGroupRef<'a>],
    subheaders: &mut Vec<[u8; GROUP_SUBHEADER_LEN]>,
    record_lens: &mut Vec<[u8; 4]>,
    payload_len: &mut usize,
    payload_crc: &mut u32,
) -> io::Result<()> {
    for g in groups {
        let rec_count = u32::try_from(g.records.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many records for group"))?;
        let mut sub = [0u8; GROUP_SUBHEADER_LEN];
        sub[0..8].copy_from_slice(&g.group.0.to_le_bytes());
        sub[8..16].copy_from_slice(&g.persist_id.0.to_le_bytes());
        sub[16] = u8::from(g.replace);
        sub[17] = u8::from(g.removed);
        sub[20..24].copy_from_slice(&rec_count.to_le_bytes());
        *payload_crc = crc32c::crc32c_append(*payload_crc, &sub);
        *payload_len = payload_len
            .checked_add(GROUP_SUBHEADER_LEN)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL payload size overflow"))?;
        subheaders.push(sub);

        for rec in g.records {
            let rlen = u32::try_from(rec.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "record exceeds u32::MAX"))?;
            let len_le = rlen.to_le_bytes();
            *payload_crc = crc32c::crc32c_append(*payload_crc, &len_le);
            if !rec.head().is_empty() {
                *payload_crc = crc32c::crc32c_append(*payload_crc, rec.head());
            }
            if !rec.tail().is_empty() {
                *payload_crc = crc32c::crc32c_append(*payload_crc, rec.tail());
            }
            *payload_len = payload_len
                .checked_add(4 + rec.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL payload size overflow"))?;
            record_lens.push(len_le);
        }
    }
    Ok(())
}

struct CommitHeaderSpec {
    shard_id: ShardId,
    batch_id: u64,
    flags: u16,
    count_field: u32,
    payload_len: usize,
    payload_crc: u32,
}

struct CommitParts<'a> {
    sub_batch_headers: Vec<([u8; SUB_BATCH_HEADER_LEN], usize)>,
    subheaders: Vec<[u8; GROUP_SUBHEADER_LEN]>,
    record_lens: Vec<[u8; 4]>,
    groups: Vec<BatchGroupRef<'a>>,
}

fn finish_commit<'a>(spec: CommitHeaderSpec, parts: CommitParts<'a>) -> io::Result<EncodedBatch<'a>> {
    let payload_len_u32 = u32::try_from(spec.payload_len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL batch exceeds u32::MAX"))?;
    let mut header = [0u8; BATCH_HEADER_LEN];
    header[0..4].copy_from_slice(&WAL_MAGIC);
    header[4..6].copy_from_slice(&WAL_VERSION.to_le_bytes());
    header[6..8].copy_from_slice(&spec.flags.to_le_bytes());
    header[8..12].copy_from_slice(&spec.shard_id.0.to_le_bytes());
    header[12..20].copy_from_slice(&spec.batch_id.to_le_bytes());
    header[20..24].copy_from_slice(&spec.count_field.to_le_bytes());
    header[24..28].copy_from_slice(&payload_len_u32.to_le_bytes());
    let header_crc = crc32c::crc32c(&header[0..32]);
    header[32..36].copy_from_slice(&header_crc.to_le_bytes());
    header[36..40].copy_from_slice(&spec.payload_crc.to_le_bytes());

    let raw_len = BATCH_HEADER_LEN
        .checked_add(spec.payload_len)
        .and_then(|v| v.checked_add(BATCH_TRAILER_LEN))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL commit length overflow"))?;
    let num_sectors = raw_len.div_ceil(SECTOR_PAYLOAD_LEN);
    let total_aligned_len = num_sectors
        .checked_mul(SECTOR_SIZE)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL aligned length overflow"))?;
    let padding_len = num_sectors * SECTOR_PAYLOAD_LEN - raw_len;
    let mut sector_headers = Vec::with_capacity(num_sectors);
    for s in 0..num_sectors {
        let idx = u32::try_from(s)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL sector count exceeds u32::MAX"))?;
        let mut sh = [0u8; SECTOR_HEADER_LEN];
        sh[0..4].copy_from_slice(&SECTOR_MAGIC);
        sh[4..8].copy_from_slice(&idx.to_le_bytes());
        sector_headers.push(sh);
    }
    Ok(EncodedBatch {
        sector_headers,
        header,
        sub_batch_headers: parts.sub_batch_headers,
        subheaders: parts.subheaders,
        record_lens: parts.record_lens,
        groups: parts.groups,
        padding_len,
        total_aligned_len,
    })
}

impl<'a> EncodedBatch<'a> {
    /// Builds zero-copy serialization metadata and CRC-32C checksums for a single-shard batch.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if flags are invalid or payload/counts overflow `u32`.
    pub fn encode(
        shard_id: ShardId,
        batch_id: u64,
        flags: u16,
        groups: Vec<BatchGroupRef<'a>>,
    ) -> io::Result<Self> {
        if flags & !(WAL_KNOWN_FLAGS & !FLAG_COALESCED) != 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "unknown WAL batch flags"));
        }
        let group_count = u32::try_from(groups.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many groups in WAL batch"))?;
        let mut subheaders = Vec::with_capacity(groups.len());
        let total_records: usize = groups.iter().map(|g| g.records.len()).sum();
        let mut record_lens = Vec::with_capacity(total_records);
        let mut payload_len = 0usize;
        let mut payload_crc = 0u32;
        encode_group_refs(&groups, &mut subheaders, &mut record_lens, &mut payload_len, &mut payload_crc)?;
        finish_commit(
            CommitHeaderSpec {
                shard_id,
                batch_id,
                flags,
                count_field: group_count,
                payload_len,
                payload_crc,
            },
            CommitParts { sub_batch_headers: Vec::new(), subheaders, record_lens, groups },
        )
    }

    /// Encodes multiple shard sub-batches into ONE physical `FLAG_COALESCED` WAL commit so a
    /// torn `pwritev` can never leave a later valid sub-batch after an unwritten earlier sector.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if `sub_batches` is empty, flags are invalid, or
    /// payload/counts overflow `u32`.
    pub fn encode_coalesced(sub_batches: Vec<CoalescedSubBatch<'a>>) -> io::Result<Self> {
        if sub_batches.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty coalesced WAL commit"));
        }
        let sub_count = u32::try_from(sub_batches.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many coalesced sub-batches"))?;
        let total_groups: usize = sub_batches.iter().map(|s| s.groups.len()).sum();
        let total_records: usize =
            sub_batches.iter().flat_map(|s| s.groups.iter()).map(|g| g.records.len()).sum();
        let mut sub_batch_headers = Vec::with_capacity(sub_batches.len());
        let mut subheaders = Vec::with_capacity(total_groups);
        let mut record_lens = Vec::with_capacity(total_records);
        let mut flat_groups = Vec::with_capacity(total_groups);
        let mut payload_len = 0usize;
        let mut payload_crc = 0u32;

        for sb in sub_batches {
            if sb.flags & !(WAL_KNOWN_FLAGS & !FLAG_COALESCED) != 0 {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "unknown WAL sub-batch flags"));
            }
            let gcount = u32::try_from(sb.groups.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many groups in sub-batch"))?;
            let mut sh = [0u8; SUB_BATCH_HEADER_LEN];
            sh[0..4].copy_from_slice(&sb.shard_id.0.to_le_bytes());
            sh[4..12].copy_from_slice(&sb.batch_id.to_le_bytes());
            sh[12..14].copy_from_slice(&sb.flags.to_le_bytes());
            sh[16..20].copy_from_slice(&gcount.to_le_bytes());
            payload_crc = crc32c::crc32c_append(payload_crc, &sh);
            payload_len = payload_len
                .checked_add(SUB_BATCH_HEADER_LEN)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL payload size overflow"))?;
            encode_group_refs(
                &sb.groups,
                &mut subheaders,
                &mut record_lens,
                &mut payload_len,
                &mut payload_crc,
            )?;
            sub_batch_headers.push((sh, sb.groups.len()));
            flat_groups.extend(sb.groups);
        }

        finish_commit(
            CommitHeaderSpec {
                shard_id: ShardId(u32::MAX),
                batch_id: 0,
                flags: FLAG_COALESCED,
                count_field: sub_count,
                payload_len,
                payload_crc,
            },
            CommitParts { sub_batch_headers, subheaders, record_lens, groups: flat_groups },
        )
    }

    /// Encodes a slice of shard [`PersistBatch`]es as one physical WAL commit (single-shard or
    /// `FLAG_COALESCED`).
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if `batches` is empty or exceeds `u32` limits.
    pub fn encode_persist_batches(batches: &'a [(ShardId, PersistBatch)]) -> io::Result<Self> {
        let to_refs = |b: &'a PersistBatch| -> Vec<BatchGroupRef<'a>> {
            b.groups
                .iter()
                .map(|g| BatchGroupRef {
                    group: g.group,
                    persist_id: g.persist_id,
                    replace: g.mode.is_replace(),
                    removed: false,
                    records: &g.records,
                })
                .collect()
        };
        if let [(shard_id, batch)] = batches {
            return Self::encode(*shard_id, batch.id.0, 0, to_refs(batch));
        }
        let subs = batches
            .iter()
            .map(|(shard_id, batch)| CoalescedSubBatch {
                shard_id: *shard_id,
                batch_id: batch.id.0,
                flags: 0,
                groups: to_refs(batch),
            })
            .collect();
        Self::encode_coalesced(subs)
    }

    /// Returns the total aligned on-disk byte footprint of this physical commit (multiple of 512 B).
    #[must_use]
    pub fn aligned_len(&self) -> usize {
        self.total_aligned_len
    }

    /// Collects zero-copy [`IoSlice`] references over sector prefixes, headers, subheaders,
    /// lengths, frame payloads, trailer, and trailing sector padding.
    #[must_use]
    pub fn io_slices<'b>(&'b self) -> Vec<IoSlice<'b>> {
        let cap = self.sector_headers.len() * 2 + 4 + self.subheaders.len() + self.record_lens.len() * 3;
        let mut out = Vec::with_capacity(cap);
        let mut sec_idx = 0usize;
        let mut sec_rem = 0usize;
        let sector_headers = &self.sector_headers;
        let mut push_stream = |mut slice: &'b [u8]| {
            while !slice.is_empty() {
                if sec_rem == 0 {
                    out.push(IoSlice::new(&sector_headers[sec_idx]));
                    sec_idx += 1;
                    sec_rem = SECTOR_PAYLOAD_LEN;
                }
                let take = slice.len().min(sec_rem);
                out.push(IoSlice::new(&slice[..take]));
                slice = &slice[take..];
                sec_rem -= take;
            }
        };

        push_stream(&self.header);
        let mut g_idx = 0usize;
        let mut len_idx = 0usize;
        let mut push_groups = |count: usize, push: &mut dyn FnMut(&'b [u8])| {
            for _ in 0..count {
                push(&self.subheaders[g_idx]);
                let g = &self.groups[g_idx];
                g_idx += 1;
                for rec in g.records {
                    push(&self.record_lens[len_idx]);
                    len_idx += 1;
                    if !rec.head().is_empty() {
                        push(rec.head());
                    }
                    if !rec.tail().is_empty() {
                        push(rec.tail());
                    }
                }
            }
        };

        if self.sub_batch_headers.is_empty() {
            push_groups(self.groups.len(), &mut push_stream);
        } else {
            for (sh, gcount) in &self.sub_batch_headers {
                push_stream(sh);
                push_groups(*gcount, &mut push_stream);
            }
        }
        push_stream(&WAL_TRAILER);
        if self.padding_len > 0 {
            push_stream(&ZERO_SECTOR[..self.padding_len]);
        }
        debug_assert_eq!(sec_idx, self.sector_headers.len());
        debug_assert_eq!(sec_rem, 0);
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

#[cfg(all(test, not(feature = "shuttle")))]
pub(crate) fn scan_segment_bytes(bytes: &[u8]) -> io::Result<(Vec<ScannedBatch>, usize, usize)> {
    scan_segment_bytes_with_tail(bytes, true)
}
