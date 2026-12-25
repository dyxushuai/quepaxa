//! Key-range bounds, `GroupMeta` descriptors, and range-split/absorb helpers.

use std::collections::{BTreeMap, BTreeSet};

use quepaxa::NodeId;

#[path = "meta_codec.rs"]
mod meta_codec;
#[cfg(all(test, not(feature = "shuttle")))]
pub use meta_codec::{decode_group_meta, encode_group_meta};
pub use meta_codec::{decode_group_snapshot, encode_group_snapshot_from_kv};

use crate::kv::Kv;
use crate::ops::{RangeReq, Request};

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
            Request::MergeFreeze { .. }
            | Request::MergeUnfreeze { .. }
            | Request::MergeAbort { .. }
            | Request::AbsorbChunk { .. } => true,
        }
    }
}

/// Persisted child split descriptor retained on the parent so lagging replicas installing a
/// parent snapshot can materialize any missing child groups with exact range, membership, and seed KV.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompletedSplit {
    pub slot: u64,
    pub range: KeyRange,
    pub members: Vec<NodeId>,
    pub seed_kv: Kv,
}

/// Partial multi-chunk merge absorption staged until `is_last == true` commits, persisted in
/// `GroupMeta` so target snapshots remain compaction-safe even if a merge is abandoned.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StagedAbsorb {
    pub attempt: u64,
    pub source_start: Vec<u8>,
    pub source_end: Option<Vec<u8>>,
    pub next_part: u32,
    pub entries: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Persisted per-group key range and idempotency metadata (stored inside `QMSN` snapshots).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupMeta {
    pub range: KeyRange,
    pub completed_splits: BTreeMap<u64, CompletedSplit>,
    pub absorbed_sources: BTreeMap<u64, u64>,
    /// Committed `(target_group, attempt_slot)` while this group is frozen for a merge.
    pub frozen_for_merge: Option<(u64, u64)>,
    /// `(source_group, attempt_slot)` pairs explicitly aborted on this target via `Request::MergeAbort`.
    pub aborted_merges: BTreeSet<(u64, u64)>,
    pub members: Vec<NodeId>,
    pub staged_absorbs: BTreeMap<u64, StagedAbsorb>,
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
