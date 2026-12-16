//! Key-range bounds, atomic `GroupMeta` serialization, and `QMSN` snapshot codecs.

use std::collections::BTreeMap;

use bytes::Bytes;
use quepaxa::NodeId;

use crate::kv::Kv;
use crate::ops::{RangeReq, Request};
use crate::storage::{Snapshot, decode_snapshot, encode_snapshot};

const MULTI_SNAP_MAGIC: [u8; 4] = *b"QMSN";
const RANGE_MAGIC: [u8; 4] = *b"QRNG";
const RANGE_VERSION: u16 = 2;
const META_FLAG_FROZEN: u8 = 1 << 0;
const META_FLAG_MEMBERS: u8 = 1 << 1;
const META_FLAG_STAGED_ABSORBS: u8 = 1 << 3;

/// Half-open `[start, end)` key range owned by one group (`end = None` means unbounded).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl KeyRange {
    /// Whether `key` falls within `[start, end)`.
    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && self.end.as_ref().is_none_or(|e| key < e.as_slice())
    }

    /// Whether `self` and `other` share an exact finite boundary (`[A, B)` + `[B, C)`).
    #[must_use]
    pub fn is_adjacent_to(&self, other: &KeyRange) -> bool {
        (self.end.is_some() && self.end.as_deref() == Some(other.start.as_slice()))
            || (other.end.is_some() && other.end.as_deref() == Some(self.start.as_slice()))
    }

    /// Whether `key` is a valid split point (empty clone-split, or strictly inside `(start, end)`).
    #[must_use]
    pub fn can_split_at(&self, key: &[u8]) -> bool {
        key.is_empty()
            || (key > self.start.as_slice() && self.end.as_ref().is_none_or(|e| key < e.as_slice()))
    }

    fn contains_span(&self, key: &[u8], end: &[u8]) -> bool {
        if end.is_empty() {
            return self.contains(key);
        }
        if end == [0] {
            return key >= self.start.as_slice() && self.end.is_none();
        }
        if end <= key {
            return self.contains(key);
        }
        key >= self.start.as_slice() && self.end.as_ref().is_none_or(|e| end <= e.as_slice())
    }

    /// Whether a `Delete` range `(key, end)` falls completely within `[start, end)`.
    #[must_use]
    pub fn contains_delete_range(&self, key: &[u8], end: &[u8]) -> bool {
        self.contains_span(key, end)
    }

    /// Whether a `RangeReq` falls completely within `[start, end)`.
    #[must_use]
    pub fn contains_read_range(&self, range: &RangeReq) -> bool {
        self.contains_span(&range.key, &range.end)
    }

    /// Whether write request `req` targets only keys within `[start, end)`.
    #[must_use]
    pub fn allows_request(&self, req: &Request) -> bool {
        match req {
            Request::Range(r) => self.contains_read_range(r),
            Request::Put { key, .. } => self.contains(key),
            Request::Delete { key, end, .. } => self.contains_delete_range(key, end),
            Request::Txn { compares, success, failure } => {
                compares.iter().all(|c| self.contains(&c.key))
                    && success.iter().all(|r| self.allows_request(r))
                    && failure.iter().all(|r| self.allows_request(r))
            }
            Request::Split { key, .. } => self.can_split_at(key),
            Request::MergeFreeze { .. } | Request::MergeUnfreeze { .. } | Request::AbsorbChunk { .. } => true,
        }
    }
}

/// Partial multi-chunk merge absorption staged until `is_last == true` commits, persisted in
/// `GroupMeta` so target snapshots remain compaction-safe even if a merge is abandoned.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StagedAbsorb {
    pub source_start: Vec<u8>,
    pub source_end: Option<Vec<u8>>,
    pub next_part: u32,
    pub entries: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Persisted per-group key range and idempotency metadata (stored inside `QMSN` snapshots).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupMeta {
    pub range: KeyRange,
    pub completed_splits: BTreeMap<u64, u64>,
    pub absorbed_sources: BTreeMap<u64, u64>,
    pub frozen_for_merge: Option<u64>,
    pub members: Vec<NodeId>,
    pub staged_absorbs: BTreeMap<u64, StagedAbsorb>,
}

/// Encodes `GroupMeta` into a CRC32C-checksummed byte vector for atomic storage inside `QMSN`.
#[must_use]
pub fn encode_group_meta(meta: &GroupMeta) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&RANGE_MAGIC);
    buf.extend_from_slice(&RANGE_VERSION.to_le_bytes());
    let has_end = u8::from(meta.range.end.is_some());
    let flags = (u8::from(meta.frozen_for_merge.is_some()) * META_FLAG_FROZEN)
        | (u8::from(!meta.members.is_empty()) * META_FLAG_MEMBERS)
        | (u8::from(!meta.staged_absorbs.is_empty()) * META_FLAG_STAGED_ABSORBS);
    buf.push(has_end);
    buf.push(flags);
    buf.extend_from_slice(&(meta.range.start.len() as u32).to_le_bytes());
    buf.extend_from_slice(&meta.range.start);
    if let Some(end) = &meta.range.end {
        buf.extend_from_slice(&(end.len() as u32).to_le_bytes());
        buf.extend_from_slice(end);
    } else {
        buf.extend_from_slice(&0u32.to_le_bytes());
    }
    buf.extend_from_slice(&(meta.completed_splits.len() as u32).to_le_bytes());
    for (&id, &slot) in &meta.completed_splits {
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&slot.to_le_bytes());
    }
    buf.extend_from_slice(&(meta.absorbed_sources.len() as u32).to_le_bytes());
    for (&id, &slot) in &meta.absorbed_sources {
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&slot.to_le_bytes());
    }
    if let Some(target) = meta.frozen_for_merge {
        buf.extend_from_slice(&target.to_le_bytes());
    }
    if !meta.members.is_empty() {
        buf.extend_from_slice(&(meta.members.len() as u32).to_le_bytes());
        for m in &meta.members {
            buf.extend_from_slice(&m.0.to_le_bytes());
        }
    }
    if !meta.staged_absorbs.is_empty() {
        buf.extend_from_slice(&(meta.staged_absorbs.len() as u32).to_le_bytes());
        for (&src, st) in &meta.staged_absorbs {
            buf.extend_from_slice(&src.to_le_bytes());
            buf.extend_from_slice(&st.next_part.to_le_bytes());
            buf.push(u8::from(st.source_end.is_some()));
            buf.extend_from_slice(&(st.source_start.len() as u32).to_le_bytes());
            buf.extend_from_slice(&st.source_start);
            if let Some(end) = &st.source_end {
                buf.extend_from_slice(&(end.len() as u32).to_le_bytes());
                buf.extend_from_slice(end);
            } else {
                buf.extend_from_slice(&0u32.to_le_bytes());
            }
            buf.extend_from_slice(&(st.entries.len() as u32).to_le_bytes());
            for (k, v) in &st.entries {
                buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
                buf.extend_from_slice(k);
                buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
                buf.extend_from_slice(v);
            }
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
    if (flags & !(META_FLAG_FROZEN | META_FLAG_MEMBERS | META_FLAG_STAGED_ABSORBS)) != 0 {
        return None;
    }
    let mut pos = 8usize;
    let take_u32 = |pos: &mut usize| -> Option<u32> {
        let s = body.get(*pos..pos.checked_add(4)?)?;
        *pos += 4;
        Some(u32::from_le_bytes(s.try_into().ok()?))
    };
    let take_u64 = |pos: &mut usize| -> Option<u64> {
        let s = body.get(*pos..pos.checked_add(8)?)?;
        *pos += 8;
        Some(u64::from_le_bytes(s.try_into().ok()?))
    };
    let start_len = take_u32(&mut pos)? as usize;
    let start = body.get(pos..pos.checked_add(start_len)?)?.to_vec();
    pos += start_len;
    let end_len = take_u32(&mut pos)? as usize;
    let end_bytes = body.get(pos..pos.checked_add(end_len)?)?.to_vec();
    pos += end_len;
    let end = has_end.then_some(end_bytes);

    let split_count = take_u32(&mut pos)? as usize;
    if split_count > body.len().saturating_sub(pos) / 16 {
        return None;
    }
    let mut completed_splits = BTreeMap::new();
    for _ in 0..split_count {
        let id = take_u64(&mut pos)?;
        let slot = take_u64(&mut pos)?;
        completed_splits.insert(id, slot);
    }
    let absorb_count = take_u32(&mut pos)? as usize;
    if absorb_count > body.len().saturating_sub(pos) / 16 {
        return None;
    }
    let mut absorbed_sources = BTreeMap::new();
    for _ in 0..absorb_count {
        let id = take_u64(&mut pos)?;
        let slot = take_u64(&mut pos)?;
        absorbed_sources.insert(id, slot);
    }
    let frozen_for_merge = if (flags & META_FLAG_FROZEN) != 0 { Some(take_u64(&mut pos)?) } else { None };
    let members = if (flags & META_FLAG_MEMBERS) != 0 {
        let count = take_u32(&mut pos)? as usize;
        if count > body.len().saturating_sub(pos) / 4 {
            return None;
        }
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(NodeId(take_u32(&mut pos)?));
        }
        out
    } else {
        Vec::new()
    };
    let mut staged_absorbs = BTreeMap::new();
    if (flags & META_FLAG_STAGED_ABSORBS) != 0 {
        let scount = take_u32(&mut pos)? as usize;
        if scount > body.len().saturating_sub(pos) / 25 {
            return None;
        }
        for _ in 0..scount {
            let src = take_u64(&mut pos)?;
            let next_part = take_u32(&mut pos)?;
            let has_send = *body.get(pos)? != 0;
            pos += 1;
            let slen = take_u32(&mut pos)? as usize;
            let source_start = body.get(pos..pos.checked_add(slen)?)?.to_vec();
            pos += slen;
            let elen = take_u32(&mut pos)? as usize;
            let end_b = body.get(pos..pos.checked_add(elen)?)?.to_vec();
            pos += elen;
            let ecount = take_u32(&mut pos)? as usize;
            if ecount > body.len().saturating_sub(pos) / 8 {
                return None;
            }
            let mut entries = Vec::with_capacity(ecount);
            for _ in 0..ecount {
                let kl = take_u32(&mut pos)? as usize;
                let k = body.get(pos..pos.checked_add(kl)?)?.to_vec();
                pos += kl;
                let vl = take_u32(&mut pos)? as usize;
                let v = body.get(pos..pos.checked_add(vl)?)?.to_vec();
                pos += vl;
                entries.push((k, v));
            }
            staged_absorbs.insert(
                src,
                StagedAbsorb { source_start, source_end: has_send.then_some(end_b), next_part, entries },
            );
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

pub(super) fn split_kv_state(parent_kv: &mut Kv, split_key: &[u8]) -> Kv {
    let rev = parent_kv.revision();
    if split_key.is_empty() {
        return Kv::restore(rev, parent_kv.iter().map(|(k, e)| (k.to_vec(), e.clone())));
    }
    let (mut left, mut right) = (Vec::new(), Vec::new());
    for (k, e) in parent_kv.iter() {
        let dst = if k >= split_key { &mut right } else { &mut left };
        dst.push((k.to_vec(), e.clone()));
    }
    *parent_kv = Kv::restore(rev, left);
    Kv::restore(rev, right)
}

pub(super) fn widen_range_for_absorb(
    meta: &mut GroupMeta,
    source_start: &[u8],
    source_end: Option<&[u8]>,
) -> bool {
    let src = KeyRange { start: source_start.to_vec(), end: source_end.map(<[u8]>::to_vec) };
    if !meta.range.is_adjacent_to(&src) {
        return false;
    }
    if meta.range.end.as_deref() == Some(source_start) {
        meta.range.end = src.end;
    } else {
        meta.range.start = src.start;
    }
    true
}
