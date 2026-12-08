//! Apply-site Split (`FR-M11`) and three-phase Merge (`FR-M12`) orchestration on [`MultiShard`].

use bytes::Bytes;
use quepaxa::{DropReason, ProposalId, Slot, Timestamp};

use super::{MultiAction, MultiShard};
use crate::lifecycle::{MergeState, SplitMarker, SplitState};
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
        self.now = self.now.max(now);
        if self.slots.contains_key(&child) {
            return Err(MultiError::GroupAlreadyExists(child));
        }
        if self.router.is_tombstoned(child, child.to_cluster_id()) {
            return Err(MultiError::Tombstoned(child));
        }
        let Some(slot) = self.slots.get_mut(&parent) else {
            return Err(MultiError::UnknownGroup(parent));
        };
        if slot.fenced {
            return Err(MultiError::Fenced);
        }
        if slot.split.is_some() || slot.merge.is_some() {
            return Err(MultiError::LifecycleConflict(parent));
        }

        let payload_len = command.len();
        let barrier_id = slot.replica.propose(now, command)?;
        slot.deferred_poll_at = None;
        slot.in_flight_props.insert(barrier_id, payload_len);
        slot.outstanding_bytes = slot.outstanding_bytes.saturating_add(payload_len as u64);
        self.shard_outstanding_proposals += 1;
        self.shard_outstanding_bytes = self.shard_outstanding_bytes.saturating_add(payload_len as u64);
        slot.split = Some(SplitState::Proposed { child, barrier_id });
        self.metrics.splits_started += 1;
        self.drain_group_actions(parent);
        Ok(barrier_id)
    }

    /// Completes an online split by creating or recovering `child_spec` (`FR-M11`).
    ///
    /// Works identically on coordinator replicas (clearing `SplitState::Ready` on `parent`) and
    /// non-initiating follower replicas (where `parent` may have `split == None` after applying the
    /// committed split entry from `MultiAction::Commit`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::InvalidLifecycleState`] if `parent` still has an uncommitted or
    /// mismatched split in flight, or any registration error from `create_group` /
    /// `recover_group_cluster`.
    pub fn complete_split(
        &mut self,
        now: Timestamp,
        parent: Option<GroupId>,
        child_spec: GroupSpec,
        init: SplitInit,
    ) -> Result<(), MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        if let Some(pid) = parent
            && let Some(pslot) = self.slots.get(&pid)
        {
            match &pslot.split {
                None => {}
                Some(SplitState::Ready { child, .. }) if *child == child_spec.id => {}
                Some(_) => return Err(MultiError::InvalidLifecycleState(pid)),
            }
        }

        match init {
            SplitInit::Fresh => self.create_group(now, child_spec)?,
            SplitInit::FromCoreState { through, core_state } => {
                self.recover_group_cluster(now, child_spec, through, core_state)?;
            }
        }
        if let Some(pid) = parent
            && let Some(pslot) = self.slots.get_mut(&pid)
            && matches!(&pslot.split, Some(SplitState::Ready { .. }))
        {
            pslot.split = None;
        }
        self.metrics.splits_completed += 1;
        Ok(())
    }

    /// Extracts a typed split completion marker once `parent` reaches [`SplitState::Ready`] for
    /// `child`, clearing `parent`'s split state without calling [`MultiShard::cancel_split`].
    ///
    /// Use this on the parent's shard when completing a cross-shard split, then pass the returned
    /// [`SplitMarker`] to [`MultiShard::complete_split_with_marker`] on the child's shard.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`], or
    /// [`MultiError::InvalidLifecycleState`] if `parent` is not in [`SplitState::Ready`] for
    /// `child`.
    pub fn take_split_marker(&mut self, parent: GroupId, child: GroupId) -> Result<SplitMarker, MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        let Some(slot) = self.slots.get_mut(&parent) else {
            return Err(MultiError::UnknownGroup(parent));
        };
        if slot.fenced {
            return Err(MultiError::Fenced);
        }
        match &slot.split {
            Some(SplitState::Ready { child: ready_child, split_slot, core_state })
                if *ready_child == child =>
            {
                let marker = SplitMarker::new(parent, child, *split_slot, core_state.clone());
                slot.split = None;
                Ok(marker)
            }
            _ => Err(MultiError::InvalidLifecycleState(parent)),
        }
    }

    /// Completes a cross-shard online split on the child shard using a [`SplitMarker`] obtained
    /// from [`MultiShard::take_split_marker`].
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::InvalidLifecycleState`] if `marker.child() != child_spec.id`, or any
    /// error from [`MultiShard::complete_split`].
    pub fn complete_split_with_marker(
        &mut self,
        now: Timestamp,
        marker: &SplitMarker,
        child_spec: GroupSpec,
        init: SplitInit,
    ) -> Result<(), MultiError> {
        if marker.child() != child_spec.id {
            return Err(MultiError::InvalidLifecycleState(marker.parent()));
        }
        self.complete_split(now, Some(marker.parent()), child_spec, init)
    }

    /// Cancels a ready or empty split state on `parent`.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownGroup`] if `parent` is not hosted on this shard, or
    /// [`MultiError::InvalidLifecycleState`] if a split barrier is currently in flight
    /// (`SplitState::Proposed`).
    pub fn cancel_split(&mut self, parent: GroupId) -> Result<(), MultiError> {
        let Some(slot) = self.slots.get_mut(&parent) else {
            return Err(MultiError::UnknownGroup(parent));
        };
        match slot.split {
            None | Some(SplitState::Ready { .. }) => {
                slot.split = None;
                Ok(())
            }
            Some(SplitState::Proposed { .. }) => Err(MultiError::InvalidLifecycleState(parent)),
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
    /// Returns [`MultiError::Fenced`], [`MultiError::InvalidConfig`],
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
            return Err(MultiError::InvalidConfig("merge source and target must differ"));
        }
        self.now = self.now.max(now);
        {
            let Some(slot) = self.slots.get(&source) else {
                return Err(MultiError::UnknownGroup(source));
            };
            if slot.fenced {
                return Err(MultiError::Fenced);
            }
            if slot.split.is_some() || slot.merge.is_some() {
                return Err(MultiError::LifecycleConflict(source));
            }
        }
        if self.router.is_tombstoned(target, target.to_cluster_id()) {
            return Err(MultiError::Tombstoned(target));
        }
        if shard_for_group(target, self.cfg.num_shards) == self.cfg.shard_id.0 as usize {
            let Some(tslot) = self.slots.get(&target) else {
                return Err(MultiError::UnknownGroup(target));
            };
            if tslot.fenced {
                return Err(MultiError::Fenced);
            }
            if tslot.merge.is_some() {
                return Err(MultiError::GroupMerging(target));
            }
        }

        let Some(slot) = self.slots.get_mut(&source) else {
            return Err(MultiError::UnknownGroup(source));
        };

        if slot.in_flight_props.is_empty() {
            let barrier_id = slot.replica.read_barrier(now)?;
            slot.deferred_poll_at = None;
            slot.pending_reads.insert(barrier_id);
            slot.merge = Some(MergeState::DrainingBarrier { target, barrier_id });
            self.metrics.merges_started += 1;
            self.drain_group_actions(source);
        } else {
            slot.merge = Some(MergeState::DrainingProposals { target });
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
    /// has not reached `MergeState::DrainReady`.
    pub fn complete_merge_remove(&mut self, source: GroupId) -> Result<(), MultiError> {
        let Some(slot) = self.slots.get(&source) else {
            return Err(MultiError::UnknownGroup(source));
        };
        if !matches!(slot.merge, Some(MergeState::DrainReady { .. })) {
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
        slot.merge = None;
        Ok(())
    }

    pub(crate) fn on_group_committed(&mut self, group: GroupId, id: ProposalId, slot_idx: Slot) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        if let Some(SplitState::Proposed { child, barrier_id }) = slot.split
            && barrier_id == id
        {
            let core_state =
                (slot.replica.emitted_index() == slot_idx.0 + 1).then(|| slot.replica.core_state());
            slot.split =
                Some(SplitState::Ready { child, split_slot: slot_idx, core_state: core_state.clone() });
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
        if let Some(MergeState::DrainingBarrier { target, barrier_id }) = slot.merge
            && barrier_id == id
        {
            slot.merge = Some(MergeState::DrainReady { target, barrier_slot });
            self.push_staged(group, MultiAction::MergeDrainReady { source: group, target, barrier_slot });
        }
    }

    pub(crate) fn on_group_dropped(&mut self, group: GroupId, id: ProposalId, reason: DropReason) {
        let mut split_abort = None;
        let mut merge_abort = None;
        if let Some(slot) = self.slots.get_mut(&group) {
            if let Some(SplitState::Proposed { child, barrier_id }) = slot.split
                && (barrier_id == id || reason == DropReason::Fenced)
            {
                slot.split = None;
                self.metrics.splits_aborted += 1;
                split_abort = Some(child);
            }
            if let Some(merge_state) = slot.merge {
                let target = match merge_state {
                    MergeState::DrainingProposals { target } => {
                        (reason == DropReason::Fenced).then_some(target)
                    }
                    MergeState::DrainingBarrier { target, barrier_id } => {
                        (barrier_id == id || reason == DropReason::Fenced).then_some(target)
                    }
                    MergeState::DrainReady { target, .. } => (reason == DropReason::Fenced).then_some(target),
                };
                if let Some(target) = target {
                    slot.merge = None;
                    self.metrics.merges_aborted += 1;
                    merge_abort = Some(target);
                }
            }
        }
        if let Some(child) = split_abort {
            self.push_staged(group, MultiAction::SplitAborted { parent: group, child, reason });
        }
        if let Some(target) = merge_abort {
            self.push_staged(group, MultiAction::MergeAborted { source: group, target });
        }
    }

    pub(crate) fn abort_lifecycle_on_fence(&mut self, group: GroupId) {
        let mut split_abort = None;
        let mut merge_abort = None;
        if let Some(slot) = self.slots.get_mut(&group) {
            if let Some(SplitState::Proposed { child, .. }) = slot.split {
                slot.split = None;
                self.metrics.splits_aborted += 1;
                split_abort = Some(child);
            }
            if let Some(merge_state) = slot.merge {
                let target = match merge_state {
                    MergeState::DrainingProposals { target }
                    | MergeState::DrainingBarrier { target, .. }
                    | MergeState::DrainReady { target, .. } => target,
                };
                slot.merge = None;
                self.metrics.merges_aborted += 1;
                merge_abort = Some(target);
            }
        }
        if let Some(child) = split_abort {
            self.push_staged(
                group,
                MultiAction::SplitAborted { parent: group, child, reason: DropReason::Fenced },
            );
        }
        if let Some(target) = merge_abort {
            self.push_staged(group, MultiAction::MergeAborted { source: group, target });
        }
    }

    pub(crate) fn maybe_advance_merge_drain(&mut self, group: GroupId) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        let Some(MergeState::DrainingProposals { target }) = slot.merge else {
            return;
        };
        if !slot.in_flight_props.is_empty() {
            return;
        }
        if slot.fenced {
            slot.merge = None;
            self.metrics.merges_aborted += 1;
            self.push_staged(group, MultiAction::MergeAborted { source: group, target });
            return;
        }
        match slot.replica.read_barrier(self.now) {
            Ok(barrier_id) => {
                slot.pending_reads.insert(barrier_id);
                slot.merge = Some(MergeState::DrainingBarrier { target, barrier_id });
            }
            Err(quepaxa::Error::Busy) => {}
            Err(_) => {
                slot.merge = None;
                self.metrics.merges_aborted += 1;
                self.push_staged(group, MultiAction::MergeAborted { source: group, target });
            }
        }
    }
}
