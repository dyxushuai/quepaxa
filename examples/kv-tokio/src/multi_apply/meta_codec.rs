//! Binary `QRNG` v3 `GroupMeta` and `QMSN` snapshot codecs.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use quepaxa::NodeId;

use super::{CompletedSplit, GroupMeta, KeyRange, StagedAbsorb};
use crate::kv::Kv;
use crate::storage::{Snapshot, decode_snapshot, encode_snapshot};

const MULTI_SNAP_MAGIC: [u8; 4] = *b"QMSN";
const RANGE_MAGIC: [u8; 4] = *b"QRNG";
const RANGE_VERSION: u16 = 3;
const META_FLAG_FROZEN: u8 = 1 << 0;
const META_FLAG_MEMBERS: u8 = 1 << 1;
const META_FLAG_ABORTED_MERGES: u8 = 1 << 2;
const META_FLAG_STAGED_ABSORBS: u8 = 1 << 3;
const META_FLAG_SPLIT_SEEDS: u8 = 1 << 4;

fn put_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    buf.extend_from_slice(bytes);
}

fn put_opt_range(buf: &mut Vec<u8>, range: &KeyRange) {
    buf.push(u8::from(range.end.is_some()));
    put_bytes(buf, &range.start);
    put_bytes(buf, range.end.as_deref().unwrap_or(&[]));
}

fn take_u32(body: &[u8], pos: &mut usize) -> Option<u32> {
    let s = body.get(*pos..pos.checked_add(4)?)?;
    *pos += 4;
    Some(u32::from_le_bytes(s.try_into().ok()?))
}

fn take_u64(body: &[u8], pos: &mut usize) -> Option<u64> {
    let s = body.get(*pos..pos.checked_add(8)?)?;
    *pos += 8;
    Some(u64::from_le_bytes(s.try_into().ok()?))
}

fn take_bytes(body: &[u8], pos: &mut usize) -> Option<Vec<u8>> {
    let len = take_u32(body, pos)? as usize;
    let out = body.get(*pos..pos.checked_add(len)?)?.to_vec();
    *pos += len;
    Some(out)
}

fn take_opt_range(body: &[u8], pos: &mut usize) -> Option<KeyRange> {
    let has_end = *body.get(*pos)? != 0;
    *pos += 1;
    let start = take_bytes(body, pos)?;
    let end_bytes = take_bytes(body, pos)?;
    Some(KeyRange { start, end: has_end.then_some(end_bytes) })
}

fn take_members(body: &[u8], pos: &mut usize) -> Option<Vec<NodeId>> {
    let count = take_u32(body, pos)? as usize;
    if count > body.len().saturating_sub(*pos) / 4 {
        return None;
    }
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(NodeId(take_u32(body, pos)?));
    }
    Some(out)
}

/// Encodes `GroupMeta` into a CRC32C-checksummed byte vector for atomic storage inside `QMSN`.
#[must_use]
pub fn encode_group_meta(meta: &GroupMeta) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&RANGE_MAGIC);
    buf.extend_from_slice(&RANGE_VERSION.to_le_bytes());
    let has_end = u8::from(meta.range.end.is_some());
    let split_seeds: Vec<(u64, &Kv)> = meta
        .completed_splits
        .iter()
        .filter(|(_, cs)| cs.seed_kv.revision() != 0 || cs.seed_kv.iter().next().is_some())
        .map(|(&id, cs)| (id, &cs.seed_kv))
        .collect();
    let flags = (u8::from(meta.frozen_for_merge.is_some()) * META_FLAG_FROZEN)
        | (u8::from(!meta.members.is_empty()) * META_FLAG_MEMBERS)
        | (u8::from(!meta.aborted_merges.is_empty()) * META_FLAG_ABORTED_MERGES)
        | (u8::from(!meta.staged_absorbs.is_empty()) * META_FLAG_STAGED_ABSORBS)
        | (u8::from(!split_seeds.is_empty()) * META_FLAG_SPLIT_SEEDS);
    buf.push(has_end);
    buf.push(flags);
    put_bytes(&mut buf, &meta.range.start);
    put_bytes(&mut buf, meta.range.end.as_deref().unwrap_or(&[]));

    buf.extend_from_slice(&(meta.completed_splits.len() as u32).to_le_bytes());
    for (&id, cs) in &meta.completed_splits {
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&cs.slot.to_le_bytes());
        put_opt_range(&mut buf, &cs.range);
        buf.extend_from_slice(&(cs.members.len() as u32).to_le_bytes());
        for m in &cs.members {
            buf.extend_from_slice(&m.0.to_le_bytes());
        }
    }
    buf.extend_from_slice(&(meta.absorbed_sources.len() as u32).to_le_bytes());
    for (&id, &slot) in &meta.absorbed_sources {
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&slot.to_le_bytes());
    }
    if let Some((target, attempt)) = meta.frozen_for_merge {
        buf.extend_from_slice(&target.to_le_bytes());
        buf.extend_from_slice(&attempt.to_le_bytes());
    }
    if !meta.members.is_empty() {
        buf.extend_from_slice(&(meta.members.len() as u32).to_le_bytes());
        for m in &meta.members {
            buf.extend_from_slice(&m.0.to_le_bytes());
        }
    }
    if !meta.aborted_merges.is_empty() {
        buf.extend_from_slice(&(meta.aborted_merges.len() as u32).to_le_bytes());
        for &(src, attempt) in &meta.aborted_merges {
            buf.extend_from_slice(&src.to_le_bytes());
            buf.extend_from_slice(&attempt.to_le_bytes());
        }
    }
    if !meta.staged_absorbs.is_empty() {
        buf.extend_from_slice(&(meta.staged_absorbs.len() as u32).to_le_bytes());
        for (&src, st) in &meta.staged_absorbs {
            buf.extend_from_slice(&src.to_le_bytes());
            buf.extend_from_slice(&st.attempt.to_le_bytes());
            buf.extend_from_slice(&st.next_part.to_le_bytes());
            buf.push(u8::from(st.source_end.is_some()));
            put_bytes(&mut buf, &st.source_start);
            put_bytes(&mut buf, st.source_end.as_deref().unwrap_or(&[]));
            buf.extend_from_slice(&(st.entries.len() as u32).to_le_bytes());
            for (k, v) in &st.entries {
                put_bytes(&mut buf, k);
                put_bytes(&mut buf, v);
            }
        }
    }
    if !split_seeds.is_empty() {
        buf.extend_from_slice(&(split_seeds.len() as u32).to_le_bytes());
        for (id, kv) in split_seeds {
            buf.extend_from_slice(&id.to_le_bytes());
            put_bytes(&mut buf, &encode_snapshot(0, &[], kv));
        }
    }
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf
}

/// Decodes a CRC32C-checksummed `GroupMeta` payload produced by [`encode_group_meta`].
#[must_use]
pub fn decode_group_meta(bytes: &[u8]) -> Option<GroupMeta> {
    if bytes.len() < 16 {
        return None;
    }
    let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
    let expected_crc = u32::from_le_bytes(crc_bytes.try_into().ok()?);
    if crc32c::crc32c(body) != expected_crc {
        return None;
    }
    if body.get(0..4)? != RANGE_MAGIC || u16::from_le_bytes(body.get(4..6)?.try_into().ok()?) != RANGE_VERSION
    {
        return None;
    }
    let has_end = *body.get(6)? != 0;
    let flags = *body.get(7)?;
    let all_flags = META_FLAG_FROZEN
        | META_FLAG_MEMBERS
        | META_FLAG_ABORTED_MERGES
        | META_FLAG_STAGED_ABSORBS
        | META_FLAG_SPLIT_SEEDS;
    if (flags & !all_flags) != 0 {
        return None;
    }
    let mut pos = 8usize;
    let start = take_bytes(body, &mut pos)?;
    let end_bytes = take_bytes(body, &mut pos)?;
    let end = has_end.then_some(end_bytes);

    let split_count = take_u32(body, &mut pos)? as usize;
    if split_count > body.len().saturating_sub(pos) / 29 {
        return None;
    }
    let mut completed_splits = BTreeMap::new();
    for _ in 0..split_count {
        let id = take_u64(body, &mut pos)?;
        let slot = take_u64(body, &mut pos)?;
        let range = take_opt_range(body, &mut pos)?;
        let members = take_members(body, &mut pos)?;
        completed_splits.insert(id, CompletedSplit { slot, range, members, seed_kv: Kv::default() });
    }
    let absorb_count = take_u32(body, &mut pos)? as usize;
    if absorb_count > body.len().saturating_sub(pos) / 16 {
        return None;
    }
    let mut absorbed_sources = BTreeMap::new();
    for _ in 0..absorb_count {
        let id = take_u64(body, &mut pos)?;
        let slot = take_u64(body, &mut pos)?;
        absorbed_sources.insert(id, slot);
    }
    let frozen_for_merge = if (flags & META_FLAG_FROZEN) != 0 {
        Some((take_u64(body, &mut pos)?, take_u64(body, &mut pos)?))
    } else {
        None
    };
    let members = if (flags & META_FLAG_MEMBERS) != 0 { take_members(body, &mut pos)? } else { Vec::new() };
    let mut aborted_merges = BTreeSet::new();
    if (flags & META_FLAG_ABORTED_MERGES) != 0 {
        let acount = take_u32(body, &mut pos)? as usize;
        if acount > body.len().saturating_sub(pos) / 16 {
            return None;
        }
        for _ in 0..acount {
            aborted_merges.insert((take_u64(body, &mut pos)?, take_u64(body, &mut pos)?));
        }
    }
    let mut staged_absorbs = BTreeMap::new();
    if (flags & META_FLAG_STAGED_ABSORBS) != 0 {
        let scount = take_u32(body, &mut pos)? as usize;
        if scount > body.len().saturating_sub(pos) / 33 {
            return None;
        }
        for _ in 0..scount {
            let src = take_u64(body, &mut pos)?;
            let attempt = take_u64(body, &mut pos)?;
            let next_part = take_u32(body, &mut pos)?;
            let range = take_opt_range(body, &mut pos)?;
            let ecount = take_u32(body, &mut pos)? as usize;
            if ecount > body.len().saturating_sub(pos) / 8 {
                return None;
            }
            let mut entries = Vec::with_capacity(ecount);
            for _ in 0..ecount {
                entries.push((take_bytes(body, &mut pos)?, take_bytes(body, &mut pos)?));
            }
            staged_absorbs.insert(
                src,
                StagedAbsorb {
                    attempt,
                    source_start: range.start,
                    source_end: range.end,
                    next_part,
                    entries,
                },
            );
        }
    }
    if (flags & META_FLAG_SPLIT_SEEDS) != 0 {
        let seed_count = take_u32(body, &mut pos)? as usize;
        if seed_count > body.len().saturating_sub(pos) / 12 {
            return None;
        }
        for _ in 0..seed_count {
            let id = take_u64(body, &mut pos)?;
            let raw = take_bytes(body, &mut pos)?;
            let snap = decode_snapshot(&Bytes::from(raw))?;
            if snap.through != 0 || !snap.core.is_empty() {
                return None;
            }
            let cs = completed_splits.get_mut(&id)?;
            cs.seed_kv = snap.kv;
        }
    }
    if pos != body.len() {
        return None;
    }
    Some(GroupMeta {
        range: KeyRange { start, end },
        completed_splits,
        absorbed_sources,
        frozen_for_merge,
        aborted_merges,
        members,
        staged_absorbs,
    })
}

/// Encodes a multi-group snapshot (or fresh seed) carrying atomic `GroupMeta` bounds (`QMSN`).
#[must_use]
pub fn encode_group_snapshot_from_kv(through: u64, core: &[u8], kv: &Kv, meta: &GroupMeta) -> Vec<u8> {
    let meta_bytes = encode_group_meta(meta);
    let snap_bytes = encode_snapshot(through, core, kv);
    let mut out = Vec::with_capacity(8 + meta_bytes.len() + snap_bytes.len());
    out.extend_from_slice(&MULTI_SNAP_MAGIC);
    out.extend_from_slice(&(meta_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&meta_bytes);
    out.extend_from_slice(&snap_bytes);
    out
}

/// Decodes a multi-group `QMSN` snapshot (or plain `Snapshot` fallback with default metadata).
#[must_use]
pub fn decode_group_snapshot(bytes: &Bytes) -> Option<(Snapshot, GroupMeta)> {
    if bytes.starts_with(&MULTI_SNAP_MAGIC) {
        let len_bytes: [u8; 4] = bytes.get(4..8)?.try_into().ok()?;
        let meta_len = u32::from_le_bytes(len_bytes) as usize;
        let meta_end = 8usize.checked_add(meta_len)?;
        let meta = decode_group_meta(bytes.get(8..meta_end)?)?;
        let snap = decode_snapshot(&bytes.slice(meta_end..))?;
        Some((snap, meta))
    } else {
        decode_snapshot(bytes).map(|snap| (snap, GroupMeta::default()))
    }
}
