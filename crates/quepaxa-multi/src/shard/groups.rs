//! Group registration, recovery, removal, compaction, snapshot install, and fencing (`FR-M9`).

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use bytes::Bytes;
use quepaxa::{DropReason, PersistId, Replica, Slot, Timestamp};

use super::{GroupSlot, MultiAction, MultiShard};
use crate::routing::shard_for_group;
use crate::types::{GroupId, GroupRole, GroupSpec, MultiError};

impl MultiShard {
    /// Creates a fresh group on this shard (`Replica::bootstrap(spec.config, now)`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::InvalidConfig`],
    /// [`MultiError::ClusterIdMismatch`], [`MultiError::Tombstoned`],
    /// [`MultiError::GroupAlreadyExists`], or [`MultiError::Replica`].
    pub fn create_group(&mut self, now: Timestamp, spec: GroupSpec) -> Result<(), MultiError> {
        self.register_group(now, spec, Replica::bootstrap, false)
    }

    /// Recovers an existing group from its durable records (`Replica::new(spec.config, durable, now)`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::InvalidConfig`],
    /// [`MultiError::ClusterIdMismatch`], [`MultiError::Tombstoned`],
    /// [`MultiError::GroupAlreadyExists`], or [`MultiError::Replica`].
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
    /// Returns [`MultiError::Fenced`], [`MultiError::InvalidConfig`],
    /// [`MultiError::ClusterIdMismatch`], [`MultiError::Tombstoned`],
    /// [`MultiError::GroupAlreadyExists`], or [`MultiError::Replica`].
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
        if spec.config.cluster_id[0..8] != spec.id.0.to_le_bytes() {
            return Err(MultiError::ClusterIdMismatch);
        }
        let target_shard = shard_for_group(spec.id, self.cfg.num_shards);
        if target_shard != self.cfg.shard_id.0 as usize {
            return Err(MultiError::InvalidConfig("group does not hash to this shard"));
        }
        if self.slots.contains_key(&spec.id) {
            return Err(MultiError::GroupAlreadyExists(spec.id));
        }

        // Stagger observer `follow_interval` across 16 deterministic buckets (`FR-M10`).
        let is_observer = spec.role == GroupRole::Observer || !spec.config.members.contains(&spec.config.id);
        if is_observer && let Some(base) = spec.config.follow_interval {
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

        let slot = GroupSlot {
            id: spec.id,
            wire_cluster_id,
            replica,
            role: spec.role,
            priority: spec.priority,
            max_in_flight_slots,
            fenced: false,
            active: false,
            has_timer: false,
            scheduled_deadline: None,
            deferred_poll_at: None,
            in_dirty: false,
            staged_actions: VecDeque::new(),
            next_persist_id: 0,
            in_flight_props: BTreeMap::new(),
            outstanding_bytes: 0,
            pending_reads: BTreeSet::new(),
            max_peer_commit: 0,
            durable_bytes_since_compact: 0,
            last_compact_rec_at: None,
            split: None,
            merge: None,
        };
        self.router.register(spec.id, wire_cluster_id);
        self.slots.insert(spec.id, slot);
        if recovered {
            self.metrics.groups_recovered += 1;
        } else {
            self.metrics.groups_created += 1;
        }
        self.metrics.total_groups = self.slots.len() as u64;
        self.drain_group_actions(spec.id);
        Ok(())
    }

    /// Permanently marks `group` as tombstoned on this shard if not currently hosted, preventing
    /// zombie resurrection or unknown-group actions after WAL recovery.
    pub fn tombstone_group(&mut self, group: GroupId) {
        if !self.slots.contains_key(&group) {
            self.router.retire(group, group.to_cluster_id());
        }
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

        if slot.active {
            self.active_groups = self.active_groups.saturating_sub(1);
            self.metrics.active_groups = self.active_groups as u64;
        }
        if let Some(dl) = slot.scheduled_deadline.take() {
            self.timers.remove(&(dl, group));
        }
        if slot.has_timer {
            self.active_timers = self.active_timers.saturating_sub(1);
        }
        if slot.in_dirty {
            self.dirty.retain(|&g| g != group);
        }
        self.staged_total = self.staged_total.saturating_sub(slot.staged_actions.len());
        for action in slot.staged_actions.drain(..) {
            if matches!(
                action,
                MultiAction::Dropped { .. }
                    | MultiAction::Committed { .. }
                    | MultiAction::ReadReady { .. }
                    | MultiAction::SplitAborted { .. }
                    | MultiAction::MergeAborted { .. }
                    | MultiAction::GroupRetired { .. }
            ) {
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
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        self.now = self.now.max(now);
        let Some(slot) = self.slots.get_mut(&group) else {
            return Err(MultiError::UnknownGroup(group));
        };
        if slot.fenced {
            return Err(MultiError::Fenced);
        }
        slot.replica.compact(now, through, core_state)?;
        slot.deferred_poll_at = None;
        slot.durable_bytes_since_compact = 0;
        self.drain_group_actions(group);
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
    /// Returns [`MultiError::UnknownGroup`], [`MultiError::Fenced`], or [`MultiError::Replica`].
    pub fn can_install_snapshot(
        &self,
        group: GroupId,
        through: Slot,
        core_state: &[u8],
    ) -> Result<bool, MultiError> {
        let Some(slot) = self.slots.get(&group) else {
            return Err(MultiError::UnknownGroup(group));
        };
        if self.fenced || slot.fenced {
            return Err(MultiError::Fenced);
        }
        slot.replica.can_install_snapshot(through, core_state).map_err(MultiError::Replica)
    }

    /// Installs an application snapshot on `group`, returning `true` if adopted.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`], [`MultiError::Fenced`], or [`MultiError::Replica`].
    pub fn install_snapshot(
        &mut self,
        now: Timestamp,
        group: GroupId,
        through: Slot,
        core_state: Bytes,
    ) -> Result<bool, MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        self.now = self.now.max(now);
        let Some(slot) = self.slots.get_mut(&group) else {
            return Err(MultiError::UnknownGroup(group));
        };
        if slot.fenced {
            return Err(MultiError::Fenced);
        }
        let adopted = slot.replica.install_snapshot(now, through, core_state)?;
        slot.deferred_poll_at = None;
        if adopted {
            slot.durable_bytes_since_compact = 0;
        }
        self.drain_group_actions(group);
        Ok(adopted)
    }

    /// Transitions `group` into permanently fenced state once, clearing pending persists,
    /// optionally injecting `Input::StorageFailed`, draining actions, and aborting lifecycles.
    pub(crate) fn fence_slot(&mut self, group: GroupId, storage_failed: Option<(Timestamp, PersistId)>) {
        self.persist_table.remove_pending_for(group);
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        if slot.fenced {
            return;
        }
        slot.fenced = true;
        slot.deferred_poll_at = None;
        if let Some((now, _pid)) = storage_failed {
            let _ = slot.replica.handle(now, quepaxa::Input::StorageFailed);
            self.drain_group_actions(group);
        }
        self.abort_lifecycle_on_fence(group);
    }

    /// Fences only `group` without affecting other co-located groups (e.g. if persisting an
    /// installed snapshot failed on disk).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`] if `group` is not hosted on this shard.
    pub fn fence_group(&mut self, now: Timestamp, group: GroupId) -> Result<(), MultiError> {
        self.now = self.now.max(now);
        let Some(slot) = self.slots.get(&group) else {
            return Err(MultiError::UnknownGroup(group));
        };
        let pid = PersistId(slot.next_persist_id);
        self.fence_slot(group, Some((now, pid)));
        Ok(())
    }

    /// Fences every live group on this shard and marks the shard fenced (`FR-M4`).
    pub fn fence_all(&mut self, now: Timestamp) {
        self.now = self.now.max(now);
        self.fenced = true;
        let ids: Vec<GroupId> = self.slots.keys().copied().collect();
        for gid in ids {
            self.fence_slot(gid, Some((now, PersistId(0))));
        }
        self.outbound.clear();
        self.unknown_actions.clear();
    }
}
