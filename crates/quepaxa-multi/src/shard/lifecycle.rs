//! Apply-site Split (`FR-M11`) and three-phase Merge (`FR-M12`) orchestration on [`MultiShard`].

use bytes::Bytes;
use quepaxa::{DropReason, ProposalId, Slot, Timestamp};

use super::ops::Gate;
use super::{MultiAction, MultiShard};
use crate::lifecycle::{GroupLifecycle, MergeState, SplitMarker, SplitState};
use crate::routing::shard_for_group;
use crate::types::{GroupId, GroupSpec, MultiError, SplitInit};

impl MultiShard {
    /// Starts an online split on `parent` by proposing `command` as the split barrier (`FR-M11`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`],
    /// [`MultiError::LifecycleConflict`], [`MultiError::GroupAlreadyExists`],
    /// [`MultiError::Tombstoned`], or [`MultiError::Replica`].
    pub fn begin_split(
        &mut self,
        now: Timestamp,
        parent: GroupId,
        child: GroupId,
        command: Bytes,
    ) -> Result<ProposalId, MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        if self.slots.contains_key(&child) {
            return Err(MultiError::GroupAlreadyExists(child));
        }
        if self.router.is_tombstoned(child, child.to_cluster_id()) {
            return Err(MultiError::Tombstoned(child));
        }
        let payload_len = command.len();
        let slot = self.admit(now, parent, Gate::NoLifecycle)?;
        let barrier_id = slot.replica.propose(now, command)?;
        slot.lifecycle = GroupLifecycle::Split(SplitState::Proposed { child, barrier_id });
        self.metrics.splits_started += 1;
        self.finish_proposal(parent, barrier_id, payload_len);
        Ok(barrier_id)
    }

    fn register_split_child(
        &mut self,
        now: Timestamp,
        child_spec: GroupSpec,
        init: SplitInit,
    ) -> Result<(), MultiError> {
        match init {
            SplitInit::Fresh => self.create_group(now, child_spec),
            SplitInit::FromCoreState { through, core_state } => {
                self.recover_group_cluster(now, child_spec, through, core_state)
            }
        }
    }

    /// Extracts a typed split completion marker once `parent` reaches ready state for `child`,
    /// clearing `parent`'s split state without calling [`MultiShard::cancel_split`].
    ///
    /// Pass the returned [`SplitMarker`] to [`MultiShard::complete_split_with_marker`] on the
    /// child's shard (same-shard or cross-shard).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`], or
    /// [`MultiError::InvalidLifecycleState`] if `parent` is not ready for `child`.
    pub fn take_split_marker(&mut self, parent: GroupId, child: GroupId) -> Result<SplitMarker, MultiError> {
        let slot = self.admit(self.now, parent, Gate::Any)?;
        match &slot.lifecycle {
            GroupLifecycle::Split(SplitState::Ready { child: ready_child, split_slot, core_state })
                if *ready_child == child =>
            {
                let marker = SplitMarker::new(parent, child, *split_slot, core_state.clone());
                slot.lifecycle = GroupLifecycle::Idle;
                Ok(marker)
            }
            _ => Err(MultiError::InvalidLifecycleState(parent)),
        }
    }

    /// Completes an online split on the coordinator-authorized child shard using a [`SplitMarker`]
    /// obtained from [`MultiShard::take_split_marker`] (`FR-M11`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::InvalidLifecycleState`] if
    /// `marker.child() != child_spec.id`, or any registration error from `create_group` /
    /// `recover_group_cluster`.
    pub fn complete_split_with_marker(
        &mut self,
        now: Timestamp,
        marker: &SplitMarker,
        child_spec: GroupSpec,
        init: SplitInit,
    ) -> Result<(), MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        if marker.child() != child_spec.id {
            return Err(MultiError::InvalidLifecycleState(marker.parent()));
        }
        self.register_split_child(now, child_spec, init)?;
        self.metrics.splits_completed += 1;
        Ok(())
    }

    /// Completes an online split on a non-initiating follower replica at apply time (`FR-M11`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`] or any registration error from `create_group` /
    /// `recover_group_cluster`.
    pub fn complete_split_follower(
        &mut self,
        now: Timestamp,
        child_spec: GroupSpec,
        init: SplitInit,
    ) -> Result<(), MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        self.register_split_child(now, child_spec, init)?;
        self.metrics.splits_completed += 1;
        Ok(())
    }

    /// Cancels a ready or idle split state on `parent`.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`] if `parent` is not hosted on this shard, or
    /// [`MultiError::InvalidLifecycleState`] if a split barrier is currently in flight or a merge
    /// drain is active.
    pub fn cancel_split(&mut self, parent: GroupId) -> Result<(), MultiError> {
        let Some(slot) = self.slots.get_mut(&parent) else {
            return Err(MultiError::UnknownGroup(parent));
        };
        match slot.lifecycle {
            GroupLifecycle::Idle | GroupLifecycle::Split(SplitState::Ready { .. }) => {
                slot.lifecycle = GroupLifecycle::Idle;
                Ok(())
            }
            GroupLifecycle::Split(SplitState::Proposed { .. }) | GroupLifecycle::Merge(_) => {
                Err(MultiError::InvalidLifecycleState(parent))
            }
        }
    }

    /// Begins a three-phase merge drain on `source` toward `target` (`FR-M12`).
    ///
    /// Enforces a whole-group freeze barrier: immediately rejects all new proposals on `source`
    /// (`MultiError::GroupMerging`). Once all prior in-flight proposals settle
    /// (`in_flight_props == 0`), submits `read_barrier(now)` and emits
    /// `MultiAction::MergeDrainReady` when `Action::ReadReady` resolves.
    ///
    /// Validates `target` before entering merge state: rejects `target == source`, tombstoned
    /// `target`, and local-shard missing, fenced, or merging `target`.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::SelfMerge`],
    /// [`MultiError::UnknownGroup`], [`MultiError::Tombstoned`],
    /// [`MultiError::GroupMerging`], [`MultiError::LifecycleConflict`], or [`MultiError::Replica`].
    pub fn begin_merge_drain(
        &mut self,
        now: Timestamp,
        source: GroupId,
        target: GroupId,
    ) -> Result<(), MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        if source == target {
            return Err(MultiError::SelfMerge);
        }
        let _ = self.admit(now, source, Gate::NoLifecycle)?;
        if self.router.is_tombstoned(target, target.to_cluster_id()) {
            return Err(MultiError::Tombstoned(target));
        }
        if shard_for_group(target, self.cfg.num_shards) == self.cfg.shard_id.0 as usize {
            let _ = self.check_admit(target, Gate::NotMerging)?;
        }

        let Some(slot) = self.slots.get_mut(&source) else {
            return Err(MultiError::UnknownGroup(source));
        };
        if slot.in_flight_props.is_empty() {
            let barrier_id = slot.replica.read_barrier(now)?;
            slot.pending_reads.insert(barrier_id);
            slot.lifecycle = GroupLifecycle::Merge(MergeState::DrainingBarrier { target, barrier_id });
            self.metrics.merges_started += 1;
            self.settle(source);
        } else {
            slot.lifecycle = GroupLifecycle::Merge(MergeState::DrainingProposals { target });
            self.metrics.merges_started += 1;
            self.sync_group_accounting(source);
        }
        Ok(())
    }

    /// Finalizes a completed merge drain by removing and tombstoning `source` (`FR-M12`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`] or [`MultiError::InvalidLifecycleState`] if `source`
    /// has not reached merge drain-ready state.
    pub fn complete_merge_remove(&mut self, source: GroupId) -> Result<(), MultiError> {
        let Some(slot) = self.slots.get(&source) else {
            return Err(MultiError::UnknownGroup(source));
        };
        if !matches!(slot.lifecycle, GroupLifecycle::Merge(MergeState::DrainReady { .. })) {
            return Err(MultiError::InvalidLifecycleState(source));
        }
        self.remove_group(source)?;
        self.metrics.merges_completed += 1;
        Ok(())
    }

    /// Cancels an in-progress or ready merge drain on `source`, restoring normal proposal handling.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`] if `source` is not hosted on this shard.
    pub fn cancel_merge(&mut self, source: GroupId) -> Result<(), MultiError> {
        let Some(slot) = self.slots.get_mut(&source) else {
            return Err(MultiError::UnknownGroup(source));
        };
        if slot.lifecycle.is_merging() {
            slot.lifecycle = GroupLifecycle::Idle;
        }
        Ok(())
    }

    pub(crate) fn on_group_committed(&mut self, group: GroupId, id: ProposalId, slot_idx: Slot) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        if let GroupLifecycle::Split(SplitState::Proposed { child, barrier_id }) = slot.lifecycle
            && barrier_id == id
        {
            let core_state =
                (slot.replica.emitted_index() == slot_idx.0 + 1).then(|| slot.replica.core_state());
            slot.lifecycle = GroupLifecycle::Split(SplitState::Ready {
                child,
                split_slot: slot_idx,
                core_state: core_state.clone(),
            });
            self.push_staged(
                group,
                MultiAction::SplitReady { parent: group, child, split_slot: slot_idx, core_state },
            );
        }
    }

    pub(crate) fn on_group_read_ready(&mut self, group: GroupId, id: ProposalId, barrier_slot: Slot) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        if let GroupLifecycle::Merge(MergeState::DrainingBarrier { target, barrier_id }) = slot.lifecycle
            && barrier_id == id
        {
            slot.lifecycle = GroupLifecycle::Merge(MergeState::DrainReady { target, barrier_slot });
            self.push_staged(group, MultiAction::MergeDrainReady { source: group, target, barrier_slot });
        }
    }

    pub(crate) fn on_group_dropped(&mut self, group: GroupId, id: ProposalId, reason: DropReason) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        match slot.lifecycle {
            GroupLifecycle::Split(SplitState::Proposed { child, barrier_id })
                if barrier_id == id || reason == DropReason::Fenced =>
            {
                slot.lifecycle = GroupLifecycle::Idle;
                self.metrics.splits_aborted += 1;
                self.push_staged(group, MultiAction::SplitAborted { parent: group, child, reason });
            }
            GroupLifecycle::Merge(merge_state) => {
                let target = match merge_state {
                    MergeState::DrainingProposals { target } | MergeState::DrainReady { target, .. } => {
                        (reason == DropReason::Fenced).then_some(target)
                    }
                    MergeState::DrainingBarrier { target, barrier_id } => {
                        (barrier_id == id || reason == DropReason::Fenced).then_some(target)
                    }
                };
                if let Some(target) = target {
                    slot.lifecycle = GroupLifecycle::Idle;
                    self.metrics.merges_aborted += 1;
                    self.push_staged(group, MultiAction::MergeAborted { source: group, target });
                }
            }
            GroupLifecycle::Idle | GroupLifecycle::Split(_) => {}
        }
    }

    pub(crate) fn abort_lifecycle_on_fence(&mut self, group: GroupId) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        match slot.lifecycle {
            GroupLifecycle::Split(SplitState::Proposed { child, .. }) => {
                slot.lifecycle = GroupLifecycle::Idle;
                self.metrics.splits_aborted += 1;
                self.push_staged(
                    group,
                    MultiAction::SplitAborted { parent: group, child, reason: DropReason::Fenced },
                );
            }
            GroupLifecycle::Merge(merge_state) => {
                let target = match merge_state {
                    MergeState::DrainingProposals { target }
                    | MergeState::DrainingBarrier { target, .. }
                    | MergeState::DrainReady { target, .. } => target,
                };
                slot.lifecycle = GroupLifecycle::Idle;
                self.metrics.merges_aborted += 1;
                self.push_staged(group, MultiAction::MergeAborted { source: group, target });
            }
            GroupLifecycle::Idle | GroupLifecycle::Split(SplitState::Ready { .. }) => {}
        }
    }

    pub(crate) fn maybe_advance_merge_drain(&mut self, group: GroupId) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        let GroupLifecycle::Merge(MergeState::DrainingProposals { target }) = slot.lifecycle else {
            return;
        };
        if !slot.in_flight_props.is_empty() {
            return;
        }
        if slot.replica.is_fenced() {
            slot.lifecycle = GroupLifecycle::Idle;
            self.metrics.merges_aborted += 1;
            self.push_staged(group, MultiAction::MergeAborted { source: group, target });
            return;
        }
        match slot.replica.read_barrier(self.now) {
            Ok(barrier_id) => {
                slot.pending_reads.insert(barrier_id);
                slot.lifecycle = GroupLifecycle::Merge(MergeState::DrainingBarrier { target, barrier_id });
            }
            Err(quepaxa::Error::Busy) => {}
            Err(_) => {
                slot.lifecycle = GroupLifecycle::Idle;
                self.metrics.merges_aborted += 1;
                self.push_staged(group, MultiAction::MergeAborted { source: group, target });
            }
        }
    }
}
