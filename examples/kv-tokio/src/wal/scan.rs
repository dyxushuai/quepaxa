//! Sector-tagged `QWAL v1` physical commit scanner and decoder.

use std::io;

use bytes::Bytes;
use quepaxa_multi::{GroupId, ShardId};

use super::format::{
    BATCH_HEADER_LEN, BATCH_TRAILER_LEN, FLAG_COALESCED, GROUP_SUBHEADER_LEN, SECTOR_HEADER_LEN,
    SECTOR_MAGIC, SECTOR_PAYLOAD_LEN, SECTOR_SIZE, SUB_BATCH_HEADER_LEN, ScannedBatch, ScannedGroup,
    WAL_KNOWN_FLAGS, WAL_MAGIC, WAL_TRAILER, WAL_VERSION, ZERO_SECTOR,
};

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

struct ParsedHeader {
    flags: u16,
    shard_id: ShardId,
    batch_id: u64,
    group_count: usize,
    payload_len: usize,
    payload_crc: u32,
    num_sectors: usize,
    physical_len: usize,
    trailer_physical_end: usize,
}

fn parse_commit_header(hdr: &[u8], pos: usize) -> Option<ParsedHeader> {
    let flags = u16_at(hdr, 6);
    let reserved = u32_at(hdr, 28);
    if flags & !WAL_KNOWN_FLAGS != 0 || reserved != 0 {
        return None;
    }
    let shard_id = ShardId(u32_at(hdr, 8));
    let batch_id = u64_at(hdr, 12);
    let group_count = u32_at(hdr, 20) as usize;
    let payload_len = u32_at(hdr, 24) as usize;
    let payload_crc = u32_at(hdr, 36);
    let raw_len = BATCH_HEADER_LEN.checked_add(payload_len)?.checked_add(BATCH_TRAILER_LEN)?;
    let num_sectors = raw_len.div_ceil(SECTOR_PAYLOAD_LEN);
    let physical_len = num_sectors.checked_mul(SECTOR_SIZE)?;
    let last_sec = (raw_len - 1) / SECTOR_PAYLOAD_LEN;
    let offset_in_last = ((raw_len - 1) % SECTOR_PAYLOAD_LEN) + 1;
    let trailer_physical_end = pos
        .checked_add(last_sec.checked_mul(SECTOR_SIZE)?)?
        .checked_add(SECTOR_HEADER_LEN + offset_in_last)?;
    Some(ParsedHeader {
        flags,
        shard_id,
        batch_id,
        group_count,
        payload_len,
        payload_crc,
        num_sectors,
        physical_len,
        trailer_physical_end,
    })
}

/// Reassembles the logical stream (`payload` + 4-byte `trailer`) from `num_sectors` contiguous
/// 512-byte sectors starting at `commit_bytes`, skipping each 8-byte sector prefix and the
/// 40-byte commit header at the start of sector 0.
fn extract_logical_payload_and_trailer(
    commit_bytes: &[u8],
    num_sectors: usize,
    payload_len: usize,
) -> (Vec<u8>, [u8; BATCH_TRAILER_LEN]) {
    let mut payload = Vec::with_capacity(payload_len);
    let mut trailer = [0u8; BATCH_TRAILER_LEN];
    let mut trailer_filled = 0usize;
    let mut rem_payload = payload_len;

    for s in 0..num_sectors {
        let sec = &commit_bytes[s * SECTOR_SIZE..(s + 1) * SECTOR_SIZE];
        let mut chunk = if s == 0 {
            &sec[SECTOR_HEADER_LEN + BATCH_HEADER_LEN..SECTOR_SIZE]
        } else {
            &sec[SECTOR_HEADER_LEN..SECTOR_SIZE]
        };
        if rem_payload > 0 {
            let take = chunk.len().min(rem_payload);
            payload.extend_from_slice(&chunk[..take]);
            chunk = &chunk[take..];
            rem_payload -= take;
        }
        if rem_payload == 0 && trailer_filled < BATCH_TRAILER_LEN && !chunk.is_empty() {
            let take = chunk.len().min(BATCH_TRAILER_LEN - trailer_filled);
            trailer[trailer_filled..trailer_filled + take].copy_from_slice(&chunk[..take]);
            trailer_filled += take;
        }
    }
    (payload, trailer)
}

fn sector_tag_valid(sec: &[u8], expected_idx: usize) -> bool {
    sec.len() == SECTOR_SIZE
        && sec[0..4] == SECTOR_MAGIC
        && u32::try_from(expected_idx).is_ok_and(|idx| u32_at(sec, 4) == idx)
}

fn has_valid_commit_after(bytes: &[u8], after: usize) -> bool {
    let mut probe = after.next_multiple_of(SECTOR_SIZE);
    while probe + SECTOR_SIZE <= bytes.len() {
        let rest = &bytes[probe..];
        if sector_tag_valid(&rest[..SECTOR_SIZE], 0) {
            let hdr = &rest[SECTOR_HEADER_LEN..SECTOR_HEADER_LEN + BATCH_HEADER_LEN];
            if hdr[0..4] == WAL_MAGIC
                && u16_at(hdr, 4) == WAL_VERSION
                && crc32c::crc32c(&hdr[0..32]) == u32_at(hdr, 32)
                && let Some(parsed) = parse_commit_header(hdr, probe)
                && let Some(commit_bytes) = rest.get(..parsed.physical_len)
                && (1..parsed.num_sectors)
                    .all(|s| sector_tag_valid(&commit_bytes[s * SECTOR_SIZE..(s + 1) * SECTOR_SIZE], s))
            {
                let (payload, trailer) =
                    extract_logical_payload_and_trailer(commit_bytes, parsed.num_sectors, parsed.payload_len);
                if trailer == WAL_TRAILER
                    && crc32c::crc32c(&payload) == parsed.payload_crc
                    && decode_commit_batches(&parsed, &payload).is_some()
                {
                    return true;
                }
            }
        }
        probe += SECTOR_SIZE;
    }
    false
}

/// Scans a single WAL segment buffer, stopping cleanly at pre-allocated zero space or a
/// sector-512 torn tail in the active tail segment, and failing with
/// [`io::ErrorKind::InvalidData`] on mid-log corruption or corruption in sealed non-tail segments.
pub(crate) fn scan_segment_bytes_with_tail(
    bytes: &[u8],
    is_tail: bool,
) -> io::Result<(Vec<ScannedBatch>, usize, usize)> {
    let zero_run = bytes.iter().rposition(|&b| b != 0).map_or(0, |last| last + 1);
    let mut batches = Vec::new();
    let mut pos = 0usize;

    while pos < bytes.len() {
        let rest = &bytes[pos..];
        let corrupt =
            || io::Error::new(io::ErrorKind::InvalidData, format!("WAL segment corrupt at byte {pos}"));
        if rest.len() < SECTOR_SIZE {
            if is_tail || rest.iter().all(|&b| b == 0) {
                break;
            }
            return Err(corrupt());
        }
        if rest[..SECTOR_SIZE] == ZERO_SECTOR {
            if zero_run <= pos {
                break;
            }
            if is_tail && !has_valid_commit_after(bytes, pos + SECTOR_SIZE) {
                break;
            }
            return Err(corrupt());
        }

        let header_end = pos + SECTOR_HEADER_LEN + BATCH_HEADER_LEN;
        let hdr = &rest[SECTOR_HEADER_LEN..SECTOR_HEADER_LEN + BATCH_HEADER_LEN];
        let tag0_ok = sector_tag_valid(&rest[..SECTOR_SIZE], 0);
        let magic_ok = hdr[0..4] == WAL_MAGIC;
        let version_ok = u16_at(hdr, 4) == WAL_VERSION;
        let hdr_crc_ok = crc32c::crc32c(&hdr[0..32]) == u32_at(hdr, 32);
        if !tag0_ok || !magic_ok || !version_ok || !hdr_crc_ok {
            if is_tail && zero_run < header_end {
                break;
            }
            return Err(corrupt());
        }

        let Some(parsed) = parse_commit_header(hdr, pos) else {
            return Err(corrupt());
        };
        let Some(commit_bytes) = rest.get(..parsed.physical_len) else {
            if is_tail && !has_valid_commit_after(bytes, pos + SECTOR_SIZE) {
                break;
            }
            return Err(corrupt());
        };

        let mut any_zero_sector = false;
        let mut all_tags_ok = true;
        for s in 1..parsed.num_sectors {
            let sec = &commit_bytes[s * SECTOR_SIZE..(s + 1) * SECTOR_SIZE];
            if sec == ZERO_SECTOR {
                any_zero_sector = true;
                break;
            }
            if !sector_tag_valid(sec, s) {
                all_tags_ok = false;
            }
        }
        if any_zero_sector {
            if is_tail && !has_valid_commit_after(bytes, pos + parsed.physical_len) {
                break;
            }
            return Err(corrupt());
        }
        if !all_tags_ok {
            if is_tail && zero_run < parsed.trailer_physical_end {
                break;
            }
            return Err(corrupt());
        }

        let (payload, trailer) =
            extract_logical_payload_and_trailer(commit_bytes, parsed.num_sectors, parsed.payload_len);
        if trailer != WAL_TRAILER || crc32c::crc32c(&payload) != parsed.payload_crc {
            if is_tail && zero_run < parsed.trailer_physical_end {
                break;
            }
            return Err(corrupt());
        }

        let Some(decoded) = decode_commit_batches(&parsed, &payload) else {
            return Err(corrupt());
        };
        batches.extend(decoded);
        pos += parsed.physical_len;
    }

    Ok((batches, pos, zero_run))
}

fn decode_commit_batches(parsed: &ParsedHeader, payload: &[u8]) -> Option<Vec<ScannedBatch>> {
    if parsed.flags & FLAG_COALESCED == 0 {
        let groups = decode_groups(payload, parsed.group_count)?;
        return Some(vec![ScannedBatch {
            flags: parsed.flags,
            shard_id: parsed.shard_id,
            batch_id: parsed.batch_id,
            groups,
        }]);
    }
    if parsed.flags != FLAG_COALESCED || parsed.group_count == 0 {
        return None;
    }
    let mut pos = 0usize;
    let mut out = Vec::with_capacity(parsed.group_count.min(1024));
    for _ in 0..parsed.group_count {
        let sub = payload.get(pos..pos.checked_add(SUB_BATCH_HEADER_LEN)?)?;
        pos += SUB_BATCH_HEADER_LEN;
        let shard_id = ShardId(u32_at(sub, 0));
        let batch_id = u64_at(sub, 4);
        let sub_flags = u16_at(sub, 12);
        let sub_reserved = u16_at(sub, 14);
        if sub_flags & !(WAL_KNOWN_FLAGS & !FLAG_COALESCED) != 0 || sub_reserved != 0 {
            return None;
        }
        let gcount = u32_at(sub, 16) as usize;
        let groups = decode_groups_at(payload, &mut pos, gcount)?;
        out.push(ScannedBatch { flags: sub_flags, shard_id, batch_id, groups });
    }
    if pos != payload.len() {
        return None;
    }
    Some(out)
}

fn decode_groups(payload: &[u8], group_count: usize) -> Option<Vec<ScannedGroup>> {
    let mut pos = 0usize;
    let groups = decode_groups_at(payload, &mut pos, group_count)?;
    if pos != payload.len() {
        return None;
    }
    Some(groups)
}

fn decode_groups_at(payload: &[u8], pos: &mut usize, group_count: usize) -> Option<Vec<ScannedGroup>> {
    let mut groups = Vec::with_capacity(group_count.min(1024));
    for _ in 0..group_count {
        let sub = payload.get(*pos..pos.checked_add(GROUP_SUBHEADER_LEN)?)?;
        *pos += GROUP_SUBHEADER_LEN;
        let group = GroupId(u64_at(sub, 0));
        let replace = match sub[16] {
            0 => false,
            1 => true,
            _ => return None,
        };
        let removed = match sub[17] {
            0 => false,
            1 => true,
            _ => return None,
        };
        if u16_at(sub, 18) != 0 {
            return None;
        }
        let rec_count = u32_at(sub, 20) as usize;
        let mut records = Vec::with_capacity(rec_count.min(4096));
        for _ in 0..rec_count {
            let len_bytes = payload.get(*pos..pos.checked_add(4)?)?;
            *pos += 4;
            let rlen = u32_at(len_bytes, 0) as usize;
            let rec = payload.get(*pos..pos.checked_add(rlen)?)?;
            *pos += rlen;
            records.push(Bytes::copy_from_slice(rec));
        }
        groups.push(ScannedGroup { group, replace, removed, records });
    }
    Some(groups)
}
