//! Per-shard multi-group KV apply state machine (`MultiApplier`).
//!
//! Each shard worker owns its own [`MultiApplier`] exclusively (zero cross-shard locks), keeping
//! per-`GroupId` [`Kv`] state, key-range boundaries, applied slot watermarks, linearizable
//! [`Pending`] client replies, and deterministic apply-site Split / Absorb state transitions.

use std::collections::BTreeMap;

#[cfg(all(test, not(feature = "shuttle")))]
use bytes::Bytes;
use quepaxa::{DropReason, Entry, NodeId, ProposalId};
use quepaxa_multi::GroupId;
use tokio::sync::oneshot;

use crate::client::{Failure, Pending, Reply};
use crate::kv::Kv;
use crate::ops::{self, RangeReq, Request};

mod lifecycle;
mod meta;
use lifecycle::apply_lifecycle_request;
#[cfg(all(test, not(feature = "shuttle")))]
pub use meta::{CompletedSplit, decode_group_meta, encode_group_meta};
pub use meta::{GroupMeta, KeyRange, decode_group_snapshot, encode_group_snapshot_from_kv};

/// Deterministic lifecycle transition emitted when a replicated `Split`, `MergeFreeze`, `MergeUnfreeze`, or `Absorb` commits.
#[derive(Clone, Debug)]
pub enum CommitLifecycleEvent {
    Split { parent: GroupId, child: GroupId, parent_meta: GroupMeta },
    MergeFrozen { source: GroupId, target: GroupId, attempt: u64 },
    MergeUnfrozen { source: GroupId },
    Absorb { target: GroupId, source: GroupId, target_meta: GroupMeta },
}

/// Ready-to-create child group seed produced deterministically at `Request::Split` commit.
#[derive(Clone, Debug)]
pub struct ReadySplitSeed {
    pub kv: Kv,
    pub meta: GroupMeta,
}

pub(super) struct GroupApply {
    pub(super) kv: Kv,
    pub(super) pending: Pending,
    applied: u64,
    me: NodeId,
    min_live_incarnation: u64,
    pub(super) meta: GroupMeta,
}

/// Exclusive per-shard applier mapping every hosted [`GroupId`] to its local [`Kv`] state.
#[derive(Default)]
pub struct MultiApplier {
    groups: BTreeMap<GroupId, GroupApply>,
    ready_splits: BTreeMap<(GroupId, GroupId), ReadySplitSeed>,
}

impl std::fmt::Debug for MultiApplier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiApplier").field("group_count", &self.groups.len()).finish()
    }
}

impl MultiApplier {
    /// Creates an empty [`MultiApplier`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `group` with optional restored snapshot `(through, Kv)` state (`applied = through + 1`).
    pub fn register_group(&mut self, group: GroupId, me: NodeId, initial: Option<(u64, Kv)>) {
        self.register_group_with_meta(group, me, initial, GroupMeta::default());
    }

    /// Registers `group` with restored snapshot and persisted [`GroupMeta`].
    pub fn register_group_with_meta(
        &mut self,
        group: GroupId,
        me: NodeId,
        initial: Option<(u64, Kv)>,
        meta: GroupMeta,
    ) {
        let (applied, kv) = match initial {
            Some((through, kv)) => (through + 1, kv),
            None => (0, Kv::default()),
        };
        self.groups.insert(
            group,
            GroupApply { kv, pending: Pending::default(), applied, me, min_live_incarnation: 1, meta },
        );
    }

    /// Registers a `SplitInit::Fresh` child group with `seed_kv` and `meta` starting at `Slot(0)`.
    pub fn register_fresh_group_with_meta(&mut self, group: GroupId, me: NodeId, kv: Kv, meta: GroupMeta) {
        self.groups.insert(
            group,
            GroupApply { kv, pending: Pending::default(), applied: 0, me, min_live_incarnation: 1, meta },
        );
    }

    /// Advances the minimum incarnation expected for future local proposals after recovery replay.
    pub fn seal_recovered_incarnations(&mut self, group: GroupId, live_incarnation: u64) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.min_live_incarnation = g.min_live_incarnation.max(live_incarnation);
        }
    }

    /// Removes `group` and drops any local pending client handles.
    pub fn remove_group(&mut self, group: GroupId) {
        self.groups.remove(&group);
        self.ready_splits.retain(|&(parent, _), _| parent != group);
    }

    /// Returns whether `group` is registered.
    #[must_use]
    pub fn contains_group(&self, group: GroupId) -> bool {
        self.groups.contains_key(&group)
    }

    /// Validates whether `req` falls within `group`'s owned key range (`None` if group unknown).
    #[must_use]
    pub fn validate_write_range(&self, group: GroupId, req: &Request) -> Option<bool> {
        self.groups.get(&group).map(|g| g.meta.frozen_for_merge.is_none() && g.meta.range.allows_request(req))
    }

    /// Validates whether `range` falls within `group`'s owned key range (`None` if group unknown).
    #[must_use]
    pub fn validate_read_range(&self, group: GroupId, range: &RangeReq) -> Option<bool> {
        self.groups.get(&group).map(|g| g.meta.range.contains_read_range(range))
    }

    /// Validates whether `parent` can split at `split_key`.
    #[must_use]
    pub fn can_split(&self, parent: GroupId, split_key: &[u8]) -> Option<bool> {
        self.groups
            .get(&parent)
            .map(|g| g.meta.frozen_for_merge.is_none() && g.meta.range.can_split_at(split_key))
    }

    /// Returns whether `group` has staged (uncommitted-tail) multi-chunk absorb entries.
    #[cfg(all(test, not(feature = "shuttle")))]
    #[must_use]
    pub fn has_staged_absorbs(&self, group: GroupId) -> bool {
        self.groups.get(&group).is_some_and(|g| !g.meta.staged_absorbs.is_empty())
    }

    /// Returns `group`'s current [`KeyRange`], if hosted.
    #[must_use]
    pub fn group_range(&self, group: GroupId) -> Option<KeyRange> {
        self.groups.get(&group).map(|g| g.meta.range.clone())
    }

    /// Returns the `(target, attempt)` recorded by a committed `MergeFreeze`, if any.
    #[must_use]
    pub fn frozen_merge_info(&self, group: GroupId) -> Option<(GroupId, u64)> {
        self.groups.get(&group).and_then(|g| g.meta.frozen_for_merge.map(|(t, a)| (GroupId(t), a)))
    }

    /// Returns the merge target recorded by a committed `MergeFreeze`, if any.
    #[must_use]
    pub fn frozen_merge_target(&self, group: GroupId) -> Option<GroupId> {
        self.frozen_merge_info(group).map(|(t, _)| t)
    }

    /// Returns whether `group` has applied `Absorb` for `source`.
    #[must_use]
    pub fn has_absorbed_source(&self, group: GroupId, source: GroupId) -> bool {
        self.groups.get(&group).is_some_and(|g| g.meta.absorbed_sources.contains_key(&source.0))
    }

    /// Returns whether `group` has committed `Request::MergeAbort` for `(source, attempt)`.
    #[must_use]
    pub fn is_merge_aborted(&self, group: GroupId, source: GroupId, attempt: u64) -> bool {
        self.groups.get(&group).is_some_and(|g| g.meta.aborted_merges.contains(&(source.0, attempt)))
    }

    /// Returns all hosted `(GroupId, GroupMeta)` clones for startup lifecycle reconciliation.
    #[must_use]
    pub fn group_metas(&self) -> Vec<(GroupId, GroupMeta)> {
        self.groups.iter().map(|(&gid, g)| (gid, g.meta.clone())).collect()
    }

    /// Takes the deterministic child seed produced by committing `Request::Split` on `parent`.
    pub fn take_ready_split(&mut self, parent: GroupId, child: GroupId) -> Option<ReadySplitSeed> {
        self.ready_splits.remove(&(parent, child))
    }

    /// Records a local proposal awaiting consensus outcome.
    pub fn on_proposed(
        &mut self,
        group: GroupId,
        id: ProposalId,
        payload: Vec<u8>,
        reply: oneshot::Sender<Reply>,
    ) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.pending.write(id, payload, reply);
        }
    }

    /// Applies committed `entries` at `slot` for `group` in exact slot order, returning any
    /// replicated `Split` / `Absorb` lifecycle transitions triggered at apply time.
    pub fn on_commit(&mut self, group: GroupId, slot: u64, entries: &[Entry]) -> Vec<CommitLifecycleEvent> {
        let mut events = Vec::new();
        let Some(g) = self.groups.get_mut(&group) else {
            return events;
        };
        if slot < g.applied {
            return events;
        }
        for e in entries {
            let Some(req) = Request::decode(&e.payload) else { continue };
            if apply_lifecycle_request(group, slot, e, &req, g, &mut self.ready_splits, &mut events) {
                continue;
            }
            let bad = g
                .meta
                .frozen_for_merge
                .map(|_| "group frozen for merge")
                .or_else(|| (!g.meta.range.allows_request(&req)).then_some("key outside group range"));
            if let Some(reason) = bad {
                resolve_local_write(g, slot, e, Err(reason));
                continue;
            }
            let applied = ops::apply(&mut g.kv, &req);
            resolve_local_write(g, slot, e, Ok(applied));
        }
        g.applied = slot + 1;
        events
    }

    /// Answers a local proposal that committed at `slot`.
    pub fn on_committed(&mut self, group: GroupId, id: ProposalId, slot: u64) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.pending.committed(id, slot, g.kv.revision());
        }
    }

    /// Answers a local proposal that was dropped (`Fenced`, `Superseded`, `Unresolved`, etc.).
    pub fn on_dropped(&mut self, group: GroupId, id: ProposalId, reason: DropReason) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.pending.dropped(id, reason);
        }
    }

    /// Executes a linearizable or stale range read against `group`'s current [`Kv`] state.
    #[must_use]
    pub fn read(&self, group: GroupId, range: &RangeReq) -> Option<Reply> {
        let g = self.groups.get(&group)?;
        if !g.meta.range.contains_read_range(range) {
            return Some(Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange(
                "key outside group range",
            ))));
        }
        Some(Reply::Done(ops::read(&g.kv, range)))
    }

    /// Replaces `group`'s state with an installed peer/recovered snapshot through `through`.
    pub fn install_snapshot(&mut self, group: GroupId, through: u64, kv: Kv, meta: GroupMeta) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.kv = kv;
            g.applied = through + 1;
            g.meta = meta;
        }
    }

    /// Snapshots `(Kv, GroupMeta)` in O(1) via CoW overlays for off-thread encoding/saving.
    #[must_use]
    pub fn snapshot_kv_and_meta(&mut self, group: GroupId) -> Option<(Kv, GroupMeta)> {
        let g = self.groups.get_mut(&group)?;
        Some((g.kv.snapshot(), g.meta.clone()))
    }

    /// Encodes a durable snapshot payload (`QMSN` + `GroupMeta` + `Snapshot`) for `group`.
    #[cfg(all(test, not(feature = "shuttle")))]
    #[must_use]
    pub fn encode_group_snapshot(&self, group: GroupId, through: u64, core: &[u8]) -> Option<Bytes> {
        let g = self.groups.get(&group)?;
        Some(Bytes::from(encode_group_snapshot_from_kv(through, core, &g.kv, &g.meta)))
    }

    /// Exports all key-value pairs from `source` in deterministic FNV-1a shard order for replicated `Absorb`.
    #[must_use]
    pub fn export_kv_pairs(&self, source: GroupId) -> Vec<(Vec<u8>, Vec<u8>)> {
        let Some(g) = self.groups.get(&source) else {
            return Vec::new();
        };
        g.kv.iter().map(|(k, e)| (k.to_vec(), e.value.to_vec())).collect()
    }

    /// Returns the number of hosted groups and total KV entries across all groups on this shard.
    #[must_use]
    pub fn counts(&self) -> (usize, usize) {
        let keys: usize = self.groups.values().map(|g| g.kv.len()).sum();
        (self.groups.len(), keys)
    }

    /// Returns hosted group ids and their key ranges for multi-group client routing.
    #[must_use]
    pub fn group_ranges(&self) -> Vec<(GroupId, KeyRange)> {
        self.groups.iter().map(|(&gid, g)| (gid, g.meta.range.clone())).collect()
    }

    /// Returns hosted group ids currently frozen for merge.
    #[must_use]
    pub fn frozen_groups(&self) -> Vec<GroupId> {
        self.groups.iter().filter_map(|(&gid, g)| g.meta.frozen_for_merge.map(|_| gid)).collect()
    }
}

pub(super) fn record_lifecycle_applied(g: &mut GroupApply, slot: u64, e: &Entry, response: ops::Response) {
    if g.pending.has_writes() {
        resolve_local_write(g, slot, e, Ok(ops::Applied { revision: g.kv.revision(), response }));
    }
}

pub(super) fn resolve_local_write(
    g: &mut GroupApply,
    slot: u64,
    e: &Entry,
    outcome: Result<ops::Applied, &'static str>,
) {
    if e.origin != g.me {
        return;
    }
    if g.pending.has_writes() && e.incarnation >= g.min_live_incarnation {
        g.min_live_incarnation = e.incarnation;
        match outcome {
            Ok(applied) => g.pending.applied(slot, e.id, &e.payload, applied),
            Err(reason) => g.pending.rejected(slot, e.id, &e.payload, reason),
        }
    } else if !g.pending.has_writes() {
        g.min_live_incarnation = g.min_live_incarnation.max(e.incarnation.saturating_add(1));
    }
}
