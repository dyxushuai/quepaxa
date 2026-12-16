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

mod meta;
pub use meta::{GroupMeta, KeyRange, decode_group_snapshot, encode_group_snapshot_from_kv};
#[cfg(all(test, not(feature = "shuttle")))]
pub use meta::{decode_group_meta, encode_group_meta};
use meta::{split_kv_state, widen_range_for_absorb};

/// Deterministic lifecycle transition emitted when a replicated `Split`, `MergeFreeze`, `MergeUnfreeze`, or `Absorb` commits.
#[derive(Clone, Debug)]
pub enum CommitLifecycleEvent {
    Split { parent: GroupId, child: GroupId, parent_meta: GroupMeta },
    MergeFrozen { source: GroupId, target: GroupId },
    MergeUnfrozen { source: GroupId },
    Absorb { target: GroupId, source: GroupId, target_meta: GroupMeta },
}

/// Ready-to-create child group seed produced deterministically at `Request::Split` commit.
#[derive(Clone, Debug)]
pub struct ReadySplitSeed {
    pub kv: Kv,
    pub meta: GroupMeta,
}

struct StagedAbsorb {
    source_start: Vec<u8>,
    source_end: Option<Vec<u8>>,
    next_part: u32,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
}

struct GroupApply {
    kv: Kv,
    pending: Pending,
    applied: u64,
    me: NodeId,
    min_live_incarnation: u64,
    meta: GroupMeta,
    staged_absorbs: BTreeMap<u64, StagedAbsorb>,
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
            GroupApply {
                kv,
                pending: Pending::default(),
                applied,
                me,
                min_live_incarnation: 1,
                meta,
                staged_absorbs: BTreeMap::new(),
            },
        );
    }

    /// Registers a `SplitInit::Fresh` child group with `seed_kv` and `meta` starting at `Slot(0)`.
    pub fn register_fresh_group_with_meta(&mut self, group: GroupId, me: NodeId, kv: Kv, meta: GroupMeta) {
        self.groups.insert(
            group,
            GroupApply {
                kv,
                pending: Pending::default(),
                applied: 0,
                me,
                min_live_incarnation: 1,
                meta,
                staged_absorbs: BTreeMap::new(),
            },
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
    #[must_use]
    pub fn has_staged_absorbs(&self, group: GroupId) -> bool {
        self.groups.get(&group).is_some_and(|g| !g.staged_absorbs.is_empty())
    }

    /// Returns `group`'s current [`KeyRange`], if hosted.
    #[must_use]
    pub fn group_range(&self, group: GroupId) -> Option<KeyRange> {
        self.groups.get(&group).map(|g| g.meta.range.clone())
    }

    /// Returns the merge target recorded by a committed `MergeFreeze`, if any.
    #[must_use]
    pub fn frozen_merge_target(&self, group: GroupId) -> Option<GroupId> {
        self.groups.get(&group).and_then(|g| g.meta.frozen_for_merge.map(GroupId))
    }

    /// Returns whether `group` has applied `Absorb` for `source`.
    #[must_use]
    pub fn has_absorbed_source(&self, group: GroupId, source: GroupId) -> bool {
        self.groups.get(&group).is_some_and(|g| g.meta.absorbed_sources.contains_key(&source.0))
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
            match &req {
                Request::MergeFreeze { target, source_start, source_end } => {
                    if g.meta.range.start != *source_start || g.meta.range.end != *source_end {
                        if g.pending.has_writes() {
                            resolve_local_write(g, slot, e, Err("source range changed"));
                        }
                        continue;
                    }
                    match g.meta.frozen_for_merge {
                        None => {
                            g.meta.frozen_for_merge = Some(*target);
                            events.push(CommitLifecycleEvent::MergeFrozen {
                                source: group,
                                target: GroupId(*target),
                            });
                            record_lifecycle_applied(g, slot, e, ops::Response::MergeFreeze);
                        }
                        Some(prev) if prev == *target => {
                            record_lifecycle_applied(g, slot, e, ops::Response::MergeFreeze);
                        }
                        Some(_) => {
                            if g.pending.has_writes() {
                                resolve_local_write(g, slot, e, Err("group frozen for merge"));
                            }
                        }
                    }
                }
                Request::MergeUnfreeze { target } => match g.meta.frozen_for_merge {
                    Some(prev) if prev == *target => {
                        g.meta.frozen_for_merge = None;
                        events.push(CommitLifecycleEvent::MergeUnfrozen { source: group });
                        record_lifecycle_applied(g, slot, e, ops::Response::MergeUnfreeze);
                    }
                    None => record_lifecycle_applied(g, slot, e, ops::Response::MergeUnfreeze),
                    Some(_) => {
                        if g.pending.has_writes() {
                            resolve_local_write(g, slot, e, Err("merge freeze target mismatch"));
                        }
                    }
                },
                Request::Split { key, child, members } => {
                    let bad = g.meta.frozen_for_merge.map(|_| "group frozen for merge").or_else(|| {
                        (!g.meta.range.can_split_at(key)).then_some("split key outside parent range")
                    });
                    if let Some(reason) = bad {
                        if g.pending.has_writes() {
                            resolve_local_write(g, slot, e, Err(reason));
                        }
                        continue;
                    }
                    let child_id = GroupId(*child);
                    if !g.meta.completed_splits.contains_key(child) {
                        g.staged_absorbs.clear();
                        let child_kv = split_kv_state(&mut g.kv, key);
                        let (child_start, child_end) = if key.is_empty() {
                            (g.meta.range.start.clone(), g.meta.range.end.clone())
                        } else {
                            let prev_end = g.meta.range.end.replace(key.clone());
                            (key.clone(), prev_end)
                        };
                        let child_meta = GroupMeta {
                            range: KeyRange { start: child_start, end: child_end },
                            members: members.iter().copied().map(NodeId).collect(),
                            ..Default::default()
                        };
                        self.ready_splits
                            .insert((group, child_id), ReadySplitSeed { kv: child_kv, meta: child_meta });
                        g.meta.completed_splits.insert(*child, slot);
                        events.push(CommitLifecycleEvent::Split {
                            parent: group,
                            child: child_id,
                            parent_meta: g.meta.clone(),
                        });
                    }
                    record_lifecycle_applied(g, slot, e, ops::Response::Split);
                }
                Request::AbsorbChunk { source, part, is_last, source_start, source_end, entries } => {
                    if g.meta.frozen_for_merge.is_some() {
                        if g.pending.has_writes() {
                            resolve_local_write(g, slot, e, Err("group frozen for merge"));
                        }
                        continue;
                    }
                    if g.meta.absorbed_sources.contains_key(source) {
                        record_lifecycle_applied(g, slot, e, ops::Response::Absorb);
                        continue;
                    }
                    let src_range = KeyRange { start: source_start.clone(), end: source_end.clone() };
                    if !g.meta.range.is_adjacent_to(&src_range) {
                        if g.pending.has_writes() {
                            resolve_local_write(g, slot, e, Err("non-adjacent merge range"));
                        }
                        continue;
                    }
                    let final_entries = if *part == 0 {
                        g.staged_absorbs.remove(source);
                        if *is_last {
                            None
                        } else {
                            g.staged_absorbs.insert(
                                *source,
                                StagedAbsorb {
                                    source_start: source_start.clone(),
                                    source_end: source_end.clone(),
                                    next_part: 1,
                                    entries: entries.clone(),
                                },
                            );
                            record_lifecycle_applied(g, slot, e, ops::Response::Absorb);
                            continue;
                        }
                    } else {
                        let valid_cont = g.staged_absorbs.get(source).is_some_and(|st| {
                            st.next_part == *part
                                && st.source_start == *source_start
                                && st.source_end == *source_end
                        });
                        if !valid_cont {
                            if g.pending.has_writes() {
                                resolve_local_write(g, slot, e, Err("out-of-order absorb chunk"));
                            }
                            continue;
                        }
                        if !*is_last {
                            let st = g.staged_absorbs.get_mut(source).expect("checked present");
                            st.next_part += 1;
                            st.entries.extend(entries.iter().cloned());
                            record_lifecycle_applied(g, slot, e, ops::Response::Absorb);
                            continue;
                        }
                        let mut st = g.staged_absorbs.remove(source).expect("checked present");
                        st.entries.extend(entries.iter().cloned());
                        Some(st.entries)
                    };
                    let applied = match final_entries {
                        None => ops::apply(&mut g.kv, &req),
                        Some(all_entries) => {
                            let merged = Request::AbsorbChunk {
                                source: *source,
                                part: 0,
                                is_last: true,
                                source_start: source_start.clone(),
                                source_end: source_end.clone(),
                                entries: all_entries,
                            };
                            ops::apply(&mut g.kv, &merged)
                        }
                    };
                    if widen_range_for_absorb(&mut g.meta, source_start, source_end.as_deref()) {
                        g.meta.absorbed_sources.insert(*source, slot);
                        events.push(CommitLifecycleEvent::Absorb {
                            target: group,
                            source: GroupId(*source),
                            target_meta: g.meta.clone(),
                        });
                    }
                    if g.pending.has_writes() {
                        resolve_local_write(g, slot, e, Ok(applied));
                    }
                }
                _ => {
                    let bad = g.meta.frozen_for_merge.map(|_| "group frozen for merge").or_else(|| {
                        (!g.meta.range.allows_request(&req)).then_some("key outside group range")
                    });
                    if let Some(reason) = bad {
                        resolve_local_write(g, slot, e, Err(reason));
                        continue;
                    }
                    let applied = ops::apply(&mut g.kv, &req);
                    resolve_local_write(g, slot, e, Ok(applied));
                }
            }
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
            g.staged_absorbs.clear();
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

fn record_lifecycle_applied(g: &mut GroupApply, slot: u64, e: &Entry, response: ops::Response) {
    if g.pending.has_writes() {
        resolve_local_write(g, slot, e, Ok(ops::Applied { revision: g.kv.revision(), response }));
    }
}

fn resolve_local_write(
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
