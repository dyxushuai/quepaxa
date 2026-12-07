//! Per-shard multi-group KV apply state machine (`MultiApplier`).
//!
//! Each shard worker owns its own [`MultiApplier`] exclusively (zero cross-shard locks), keeping
//! per-`GroupId` [`Kv`] state, applied slot watermarks, linearizable [`Pending`] client replies,
//! and apply-site Split / Merge KV state transitions.

use std::collections::BTreeMap;

use bytes::Bytes;
use quepaxa::{DropReason, Entry, NodeId, ProposalId};
use quepaxa_multi::GroupId;
use tokio::sync::oneshot;

use crate::client::{Pending, Reply};
use crate::kv::{self, Kv};
use crate::ops::{self, RangeReq, Request};
use crate::storage::encode_snapshot;

struct GroupApply {
    kv: Kv,
    pending: Pending,
    applied: u64,
    me: NodeId,
    min_live_incarnation: u64,
}

/// Exclusive per-shard applier mapping every hosted [`GroupId`] to its local [`Kv`] state.
#[derive(Default)]
pub struct MultiApplier {
    groups: BTreeMap<GroupId, GroupApply>,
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
        let (applied, kv) = match initial {
            Some((through, kv)) => (through + 1, kv),
            None => (0, Kv::default()),
        };
        self.groups.insert(
            group,
            GroupApply { kv, pending: Pending::default(), applied, me, min_live_incarnation: 1 },
        );
    }

    /// Registers a `SplitInit::Fresh` child group seeded with `seed_kv` starting at `Slot(0)`.
    pub fn register_fresh_group(&mut self, group: GroupId, me: NodeId, seed_kv: Kv) {
        self.groups.insert(
            group,
            GroupApply { kv: seed_kv, pending: Pending::default(), applied: 0, me, min_live_incarnation: 1 },
        );
    }

    /// Advances the minimum incarnation expected for future local proposals after recovery replay.
    pub fn seal_recovered_incarnations(&mut self, group: GroupId) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.min_live_incarnation = g.min_live_incarnation.max(2);
        }
    }

    /// Removes `group` and drops any local pending client handles.
    pub fn remove_group(&mut self, group: GroupId) {
        self.groups.remove(&group);
    }

    /// Returns whether `group` is registered.
    #[must_use]
    pub fn contains_group(&self, group: GroupId) -> bool {
        self.groups.contains_key(&group)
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

    /// Applies committed `entries` at `slot` for `group` in exact slot order.
    pub fn on_commit(&mut self, group: GroupId, slot: u64, entries: &[Entry]) {
        let Some(g) = self.groups.get_mut(&group) else {
            return;
        };
        if slot < g.applied {
            return;
        }
        for e in entries {
            let Some(req) = Request::decode(&e.payload) else { continue };
            let applied = ops::apply(&mut g.kv, &req);
            if e.origin == g.me {
                if g.pending.has_writes() && e.incarnation >= g.min_live_incarnation {
                    g.min_live_incarnation = e.incarnation;
                    g.pending.applied(slot, e.id, &e.payload, applied);
                } else if !g.pending.has_writes() {
                    g.min_live_incarnation = g.min_live_incarnation.max(e.incarnation.saturating_add(1));
                }
            }
        }
        g.applied = slot + 1;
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
        self.groups.get(&group).map(|g| Reply::Done(ops::read(&g.kv, range)))
    }

    /// Replaces `group`'s state with an installed peer/recovered snapshot through `through`.
    pub fn install_snapshot(&mut self, group: GroupId, through: u64, kv: Kv) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.kv = kv;
            g.applied = through + 1;
        }
    }

    /// Encodes a durable snapshot payload (`encode_snapshot`) for `group` at `(through, core)`.
    #[must_use]
    pub fn encode_group_snapshot(&self, group: GroupId, through: u64, core: &[u8]) -> Option<Bytes> {
        let g = self.groups.get(&group)?;
        Some(Bytes::from(encode_snapshot(through, core, &g.kv)))
    }

    /// Splits `parent`'s KV entries at `split_key`:
    /// - When `split_key` is empty, clones `parent`'s state into a new [`Kv`].
    /// - When `split_key` is non-empty, moves all keys `>= split_key` into the returned child
    ///   [`Kv`] and retains only keys `< split_key` on `parent`.
    pub fn split_kv(&mut self, parent: GroupId, split_key: &[u8]) -> Option<Kv> {
        let g = self.groups.get_mut(&parent)?;
        let rev = g.kv.revision();
        if split_key.is_empty() {
            let all: Vec<(Vec<u8>, kv::Entry)> = g.kv.iter().map(|(k, e)| (k.to_vec(), e.clone())).collect();
            return Some(Kv::restore(rev, all));
        }
        let mut left = Vec::new();
        let mut right = Vec::new();
        for (k, e) in g.kv.iter() {
            if k >= split_key {
                right.push((k.to_vec(), e.clone()));
            } else {
                left.push((k.to_vec(), e.clone()));
            }
        }
        g.kv = Kv::restore(rev, left);
        Some(Kv::restore(rev, right))
    }

    /// Exports all key-value entries from `source` for merging into a target group.
    #[must_use]
    pub fn export_entries(&self, source: GroupId) -> Vec<(Vec<u8>, kv::Entry)> {
        let Some(g) = self.groups.get(&source) else {
            return Vec::new();
        };
        g.kv.iter().map(|(k, e)| (k.to_vec(), e.clone())).collect()
    }

    /// Imports merged key-value entries into `target`.
    pub fn import_entries(&mut self, target: GroupId, entries: Vec<(Vec<u8>, kv::Entry)>) {
        let Some(g) = self.groups.get_mut(&target) else {
            return;
        };
        for (k, e) in entries {
            let rev = g.kv.next_revision();
            g.kv.put(&k, &e.value, rev);
        }
    }

    /// Returns the number of hosted groups and total KV entries across all groups on this shard.
    #[must_use]
    pub fn counts(&self) -> (usize, usize) {
        let keys: usize = self.groups.values().map(|g| g.kv.len()).sum();
        (self.groups.len(), keys)
    }
}
