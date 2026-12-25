//! Group registration, recovery, removal, compaction, snapshot install, and fencing (`FR-M9`).

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use bytes::Bytes;
use quepaxa::{DropReason, Replica, Slot, Timestamp};

use super::ops::Gate;
use super::{GroupSlot, MultiAction, MultiShard};
use crate::lifecycle::{GroupLifecycle, SplitState};
use crate::routing::shard_for_group;
use crate::types::{GroupId, GroupSpec, MultiError};

impl MultiShard {
    /// Creates a fresh group on this shard (`Replica::bootstrap(spec.config, now)`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::WrongShard`],
    /// [`MultiError::Tombstoned`], [`MultiError::GroupAlreadyExists`], or
    /// [`MultiError::Replica`].
    pub fn create_group(&mut self, now: Timestamp, spec: GroupSpec) -> Result<(), MultiError> {
        self.register_group(now, spec, Replica::bootstrap, false)
    }

    /// Recovers an existing group from its durable records (`Replica::new(spec.config, durable, now)`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::WrongShard`],
    /// [`MultiError::Tombstoned`], [`MultiError::GroupAlreadyExists`], or
    /// [`MultiError::Replica`].
    pub fn recover_group(
        &mut self,
        now: Timestamp,
        spec: GroupSpec,
        durable: impl IntoIterator<Item = Bytes>,
    ) -> Result<(), MultiError> {
        self.register_group(now, spec, |cfg, ts| Replica::new(cfg, durable, ts), true)
    }

    /// Initializes a group in a new cluster from a surviving snapshot (`Replica::recover_new_cluster`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::WrongShard`],
    /// [`MultiError::Tombstoned`], [`MultiError::GroupAlreadyExists`], or
    /// [`MultiError::Replica`].
    pub fn recover_group_cluster(
        &mut self,
        now: Timestamp,
        spec: GroupSpec,
        through: Slot,
        old_core_state: Bytes,
    ) -> Result<(), MultiError> {
        self.register_group(
            now,
            spec,
            |cfg, ts| Replica::recover_new_cluster(cfg, through, old_core_state, ts),
            true,
        )
    }

    fn register_group(
        &mut self,
        now: Timestamp,
        mut spec: GroupSpec,
        build: impl FnOnce(quepaxa::Config, Timestamp) -> Result<Replica, quepaxa::Error>,
        recovered: bool,
    ) -> Result<(), MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        self.now = self.now.max(now);
        spec.config.cluster_id[0..8].copy_from_slice(&spec.id.0.to_le_bytes());
        let target_shard = shard_for_group(spec.id, self.cfg.num_shards);
        if target_shard != self.cfg.shard_id.0 as usize {
            return Err(MultiError::WrongShard(spec.id));
        }
        if self.slots.contains_key(&spec.id) {
            return Err(MultiError::GroupAlreadyExists(spec.id));
        }

        // Stagger observer `follow_interval` across 16 deterministic buckets (`FR-M10`).
        if spec.is_observer()
            && let Some(base) = spec.config.follow_interval
        {
            let bucket = (spec.id.0 % 16) as u32;
            spec.config.follow_interval = Some(base.saturating_add((base / 16).saturating_mul(bucket)));
        }

        let max_in_flight_slots = spec.config.max_in_flight_slots;
        let mut replica = build(spec.config, now)?;
        let wire_cluster_id = replica.wire_cluster_id();
        if self.router.is_tombstoned(spec.id, wire_cluster_id) {
            return Err(MultiError::Tombstoned(spec.id));
        }

        for (peer, ts, rtt_ns) in self.rtt_cache.iter() {
            replica.note_peer_rtt(ts, peer, rtt_ns);
        }

        let delivered_emitted = replica.emitted_index();
        let was_member = replica.is_member();
        let slot = GroupSlot {
            id: spec.id,
            wire_cluster_id,
            replica,
            role: spec.role,
            was_member,
            priority: spec.priority,
            max_in_flight_slots,
            active: false,
            scheduled_deadline: None,
            deferred_poll_at: None,
            staged_actions: VecDeque::new(),
            delivered_emitted,
            next_persist_id: 0,
            in_flight_props: BTreeMap::new(),
            outstanding_bytes: 0,
            pending_reads: BTreeSet::new(),
            max_peer_commit: 0,
            durable_bytes_since_compact: 0,
            last_compact_rec_at: None,
            lifecycle: GroupLifecycle::Idle,
        };
        self.router.register(spec.id, wire_cluster_id);
        self.slots.insert(spec.id, slot);
        if recovered {
            self.metrics.groups_recovered += 1;
        } else {
            self.metrics.groups_created += 1;
        }
        self.metrics.total_groups = self.slots.len() as u64;
        self.settle(spec.id);
        Ok(())
    }

    /// Permanently marks `group` as tombstoned on this shard if not currently hosted, preventing
    /// zombie resurrection or unknown-group actions after WAL recovery.
    pub fn tombstone_group(&mut self, group: GroupId) {
        if !self.slots.contains_key(&group) {
            self.router.retire(group, group.to_cluster_id());
        }
    }

    /// Returns whether `group` has been tombstoned on this shard.
    #[must_use]
    pub fn is_group_tombstoned(&self, group: GroupId) -> bool {
        self.router.is_tombstoned(group, group.to_cluster_id())
    }

    /// Removes `group` from this shard and records permanent tombstones preventing resurrection.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`] if `group` is not hosted on this shard.
    pub fn remove_group(&mut self, group: GroupId) -> Result<(), MultiError> {
        let Some(mut slot) = self.slots.remove(&group) else {
            return Err(MultiError::UnknownGroup(group));
        };
        self.router.retire(group, slot.wire_cluster_id);
        self.persist_table.remove_pending_for(group);
        self.outbound.remove_group(group);

        if slot.active {
            self.active_groups = self.active_groups.saturating_sub(1);
            self.metrics.active_groups = self.active_groups as u64;
        }
        if let Some(dl) = slot.scheduled_deadline.take() {
            self.timers.remove(&(dl, group));
        }
        let had_staged = !slot.staged_actions.is_empty();
        debug_assert_eq!(
            had_staged,
            self.dirty.contains(&group),
            "dirty queue out of sync with staged_actions on remove_group {}",
            group.0
        );
        if had_staged {
            self.dirty.retain(|&g| g != group);
        }
        for action in slot.staged_actions.drain(..) {
            if action.is_terminal_report() || matches!(action, MultiAction::Commit { .. }) {
                self.detached_actions.push_back(action);
            }
        }
        self.shard_outstanding_proposals =
            self.shard_outstanding_proposals.saturating_sub(slot.in_flight_props.len());
        self.shard_outstanding_bytes = self.shard_outstanding_bytes.saturating_sub(slot.outstanding_bytes);
        for &id in slot.in_flight_props.keys() {
            self.detached_actions.push_back(MultiAction::Dropped { group, id, reason: DropReason::Fenced });
        }
        for &id in &slot.pending_reads {
            self.detached_actions.push_back(MultiAction::Dropped { group, id, reason: DropReason::Fenced });
        }
        match slot.lifecycle {
            GroupLifecycle::Split(SplitState::Proposed { child, .. } | SplitState::Ready { child, .. }) => {
                self.metrics.splits_aborted += 1;
                self.detached_actions.push_back(MultiAction::SplitAborted {
                    parent: group,
                    child,
                    reason: DropReason::Fenced,
                });
            }
            GroupLifecycle::Merge(state) => {
                self.metrics.merges_aborted += 1;
                self.detached_actions
                    .push_back(MultiAction::MergeAborted { source: group, target: state.target() });
            }
            GroupLifecycle::Idle => {}
        }
        self.metrics.groups_removed += 1;
        self.metrics.total_groups = self.slots.len() as u64;
        Ok(())
    }

    /// Compacts `group` through `through` using `core_state`, resetting its durable-byte tracker.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`], [`MultiError::Fenced`], or [`MultiError::Replica`].
    pub fn compact_group(
        &mut self,
        now: Timestamp,
        group: GroupId,
        through: Slot,
        core_state: Bytes,
    ) -> Result<(), MultiError> {
        let slot = self.admit(now, group, Gate::Any)?;
        slot.replica.compact(now, through, core_state)?;
        self.settle(group);
        Ok(())
    }

    /// Returns the current runtime incarnation of `group`, if hosted on this shard.
    #[must_use]
    pub fn group_incarnation(&self, group: GroupId) -> Option<u64> {
        self.slots.get(&group).map(|s| s.replica.incarnation())
    }

    /// Checks whether an application snapshot covering `0..=through` with `core_state` can be
    /// installed on `group` without mutating shard or replica state.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`], or [`MultiError::Replica`].
    pub fn can_install_snapshot(
        &self,
        group: GroupId,
        through: Slot,
        core_state: &[u8],
    ) -> Result<bool, MultiError> {
        let slot = self.check_admit(group, Gate::Any)?;
        slot.replica.can_install_snapshot(through, core_state).map_err(MultiError::Replica)
    }

    /// Installs an application snapshot on `group`, returning `true` if adopted.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`], or [`MultiError::Replica`].
    pub fn install_snapshot(
        &mut self,
        now: Timestamp,
        group: GroupId,
        through: Slot,
        core_state: Bytes,
    ) -> Result<bool, MultiError> {
        let slot = self.admit(now, group, Gate::Any)?;
        let adopted = slot.replica.install_snapshot(now, through, core_state)?;
        slot.deferred_poll_at = None;
        if adopted {
            slot.delivered_emitted = slot.delivered_emitted.max(through.0 + 1);
            let was_non_empty = !slot.staged_actions.is_empty();
            slot.staged_actions
                .retain(|a| !matches!(a, MultiAction::Commit { slot: s, .. } if *s <= through));
            if was_non_empty && slot.staged_actions.is_empty() {
                self.dirty.retain(|&g| g != group);
            }
        }
        self.drain_group_actions_with(group, adopted.then_some(through));
        Ok(adopted)
    }

    /// Transitions `group` into permanently fenced state once, clearing pending persists,
    /// calling `Replica::fence`, draining actions, and aborting lifecycles.
    pub(crate) fn fence_slot(&mut self, group: GroupId) {
        self.persist_table.remove_pending_for(group);
        self.outbound.remove_group(group);
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        slot.deferred_poll_at = None;
        if !slot.replica.is_fenced() {
            slot.replica.fence();
            self.drain_group_actions(group);
        } else {
            self.abort_lifecycle_on_fence(group);
            self.sync_group_accounting(group);
        }
    }

    /// Fences only `group` without affecting other co-located groups (e.g. if persisting an
    /// installed snapshot failed on disk).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`] if `group` is not hosted on this shard.
    pub fn fence_group(&mut self, now: Timestamp, group: GroupId) -> Result<(), MultiError> {
        self.now = self.now.max(now);
        if !self.slots.contains_key(&group) {
            return Err(MultiError::UnknownGroup(group));
        }
        self.fence_slot(group);
        Ok(())
    }

    /// Fences every live group on this shard and marks the shard fenced (`FR-M4`).
    pub fn fence_all(&mut self, now: Timestamp) {
        self.now = self.now.max(now);
        self.fenced = true;
        let ids: Vec<GroupId> = self.slots.keys().copied().collect();
        for gid in ids {
            self.fence_slot(gid);
        }
        self.outbound.clear();
        self.unknown_actions.clear();
    }

    /// Injects one node-level physical RTT measurement to `peer` across all live non-fenced groups
    /// (`FR-M14`).
    pub fn note_peer_rtt(&mut self, now: Timestamp, peer: quepaxa::NodeId, rtt_ns: u64) {
        self.now = self.now.max(now);
        self.rtt_cache.note(now, peer, rtt_ns);
        for slot in self.slots.values_mut() {
            if !slot.replica.is_fenced() {
                slot.replica.note_peer_rtt(now, peer, rtt_ns);
            }
        }
    }

    /// Rebalances `in_flight_slots` across active non-fenced groups within `total_budget` (`FR-M14`).
    ///
    /// Idle non-fenced groups are reset to `1`; fenced groups are ignored. When `total_budget == 0`
    /// or `active_groups >= total_budget`, all active groups are clamped to `1` and
    /// `metrics.window_budget_saturated` is incremented.
    pub fn rebalance_in_flight_slots(&mut self, total_budget: u32) {
        let mut active: Vec<(GroupId, u64, u32)> = Vec::new();
        for (&gid, slot) in &mut self.slots {
            if slot.replica.is_fenced() {
                continue;
            }
            if slot.replica.is_idle() {
                let _ = slot.replica.set_in_flight_slots(1);
            } else {
                let backlog = (slot.in_flight_props.len() as u64).max(1);
                active.push((gid, backlog, slot.max_in_flight_slots));
            }
        }
        let (allocs, saturated) = crate::window::WindowCoordinator::allocate(&active, total_budget);
        if saturated {
            self.metrics.window_budget_saturated += 1;
        }
        for (gid, w) in allocs {
            if let Some(slot) = self.slots.get_mut(&gid) {
                let _ = slot.replica.set_in_flight_slots(w);
            }
        }
    }
}
