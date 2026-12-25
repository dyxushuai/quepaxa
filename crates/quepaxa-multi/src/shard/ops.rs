//! Hot-path proposal, read barrier, message routing, persist ack, timer, and window operations.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;
use quepaxa::{Input, PersistId, ProposalId, Replica, Timestamp, peek_header};

use super::{GroupSlot, MAX_NEXT_SLOT, MAX_UNKNOWN_ACTIONS, MultiAction, MultiShard};
use crate::routing::RouteTarget;
use crate::types::{BatchPersistId, GroupId, GroupPriority, MultiError};

/// Lifecycle precondition enforced by [`MultiShard::admit`] and [`MultiShard::check_admit`].
#[derive(Clone, Copy)]
pub(crate) enum Gate {
    /// Any live, non-fenced group is admitted regardless of active lifecycle.
    Any,
    /// Rejects groups currently draining for a merge (`MultiError::GroupMerging`).
    NotMerging,
    /// Rejects groups with any active split or merge lifecycle (`MultiError::LifecycleConflict`).
    NoLifecycle,
}

impl Gate {
    fn check(self, slot: &GroupSlot, group: GroupId) -> Result<(), MultiError> {
        match self {
            Self::Any => Ok(()),
            Self::NotMerging if slot.lifecycle.is_merging() => Err(MultiError::GroupMerging(group)),
            Self::NoLifecycle if !slot.lifecycle.is_idle() => Err(MultiError::LifecycleConflict(group)),
            Self::NotMerging | Self::NoLifecycle => Ok(()),
        }
    }
}

impl MultiShard {
    pub(crate) fn check_admit(&self, group: GroupId, gate: Gate) -> Result<&GroupSlot, MultiError> {
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        let slot = self.slots.get(&group).ok_or(MultiError::UnknownGroup(group))?;
        if slot.replica.is_fenced() {
            return Err(MultiError::Fenced);
        }
        gate.check(slot, group)?;
        Ok(slot)
    }

    pub(crate) fn admit(
        &mut self,
        now: Timestamp,
        group: GroupId,
        gate: Gate,
    ) -> Result<&mut GroupSlot, MultiError> {
        let _ = self.check_admit(group, gate)?;
        self.now = self.now.max(now);
        self.slots.get_mut(&group).ok_or(MultiError::UnknownGroup(group))
    }

    pub(crate) fn settle(&mut self, group: GroupId) {
        if let Some(slot) = self.slots.get_mut(&group) {
            slot.deferred_poll_at = None;
        }
        self.drain_group_actions(group);
    }

    pub(crate) fn finish_proposal(&mut self, group: GroupId, id: ProposalId, payload_len: usize) {
        if let Some(slot) = self.slots.get_mut(&group) {
            slot.in_flight_props.insert(id, payload_len);
            slot.outstanding_bytes = slot.outstanding_bytes.saturating_add(payload_len as u64);
        }
        self.shard_outstanding_proposals += 1;
        self.shard_outstanding_bytes = self.shard_outstanding_bytes.saturating_add(payload_len as u64);
        self.settle(group);
    }

    pub(crate) fn admit_proposal(
        &mut self,
        now: Timestamp,
        group: GroupId,
        gate: Gate,
        payload_len: usize,
    ) -> Result<&mut GroupSlot, MultiError> {
        let (max_gp, max_gb) =
            (self.cfg.max_group_outstanding_proposals, self.cfg.max_group_outstanding_bytes);
        let (group_busy, check_shard_busy) = {
            let slot = self.admit(now, group, gate)?;
            let g_busy = slot.in_flight_props.len() >= max_gp
                || slot.outstanding_bytes.saturating_add(payload_len as u64) > max_gb;
            (g_busy, slot.priority == GroupPriority::Normal)
        };
        if group_busy {
            self.metrics.group_busy_rejects += 1;
            return Err(MultiError::GroupBusy(group));
        }
        if check_shard_busy
            && (self.shard_outstanding_proposals >= self.cfg.max_shard_outstanding_proposals
                || self.shard_outstanding_bytes.saturating_add(payload_len as u64)
                    > self.cfg.max_shard_outstanding_bytes)
        {
            self.metrics.shard_busy_rejects += 1;
            return Err(MultiError::ShardBusy);
        }
        self.slots.get_mut(&group).ok_or(MultiError::UnknownGroup(group))
    }

    fn propose_control(
        &mut self,
        now: Timestamp,
        group: GroupId,
        f: impl FnOnce(&mut Replica) -> Result<ProposalId, quepaxa::Error>,
    ) -> Result<ProposalId, MultiError> {
        let slot = self.admit(now, group, Gate::NotMerging)?;
        let id = f(&mut slot.replica)?;
        self.finish_proposal(group, id, 0);
        Ok(id)
    }

    /// Submits a proposal to `group`, enforcing per-group and shard backpressure (`FR-M8`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`],
    /// [`MultiError::GroupMerging`], [`MultiError::GroupBusy`], [`MultiError::ShardBusy`],
    /// or [`MultiError::Replica`].
    pub fn propose(
        &mut self,
        now: Timestamp,
        group: GroupId,
        payload: Bytes,
    ) -> Result<ProposalId, MultiError> {
        let payload_len = payload.len();
        let slot = self.admit_proposal(now, group, Gate::NotMerging, payload_len)?;
        let id = slot.replica.propose(now, payload)?;
        self.finish_proposal(group, id, payload_len);
        Ok(id)
    }

    /// Submits a proposal to `group` even while `group` is draining for a merge (`Gate::Any`),
    /// used for cross-group control entries such as `MergeAbort`.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`],
    /// [`MultiError::GroupBusy`], [`MultiError::ShardBusy`], or [`MultiError::Replica`].
    pub fn propose_during_merge(
        &mut self,
        now: Timestamp,
        group: GroupId,
        data: Bytes,
    ) -> Result<ProposalId, MultiError> {
        let payload_len = data.len();
        let slot = self.admit_proposal(now, group, Gate::Any, payload_len)?;
        let id = slot.replica.propose(now, data)?;
        self.finish_proposal(group, id, payload_len);
        Ok(id)
    }

    /// Requests a linearizable read barrier on `group` (`FR-M13`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`], or [`MultiError::Replica`].
    pub fn read_barrier(&mut self, now: Timestamp, group: GroupId) -> Result<ProposalId, MultiError> {
        let slot = self.admit(now, group, Gate::Any)?;
        let id = slot.replica.read_barrier(now)?;
        slot.pending_reads.insert(id);
        self.settle(group);
        Ok(id)
    }

    /// Proposes a membership reconfiguration on `group` (`FR-M9`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`],
    /// [`MultiError::GroupMerging`], or [`MultiError::Replica`].
    pub fn propose_reconfiguration(
        &mut self,
        now: Timestamp,
        group: GroupId,
        members: Vec<quepaxa::NodeId>,
        leader_order: Vec<quepaxa::NodeId>,
    ) -> Result<ProposalId, MultiError> {
        self.propose_control(now, group, |r| r.propose_reconfiguration(now, members, leader_order))
    }

    /// Proposes a leader-order update on `group` (`FR-M10`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Fenced`], [`MultiError::UnknownGroup`],
    /// [`MultiError::GroupMerging`], or [`MultiError::Replica`].
    pub fn propose_leader_order(
        &mut self,
        now: Timestamp,
        group: GroupId,
        leader_order: Vec<quepaxa::NodeId>,
    ) -> Result<ProposalId, MultiError> {
        self.propose_control(now, group, |r| r.propose_leader_order(now, leader_order))
    }

    /// Requests linearizable read barriers across multiple groups (`FR-M13`).
    pub fn read_barrier_batch(
        &mut self,
        now: Timestamp,
        groups: impl IntoIterator<Item = GroupId>,
    ) -> Vec<Result<ProposalId, MultiError>> {
        groups.into_iter().map(|g| self.read_barrier(now, g)).collect()
    }

    /// Routes an inbound Wire v5 message using zero-copy [`peek_header`] (`FR-M1`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Replica`] if the target replica returns an unexpected driver error.
    pub fn handle_message(&mut self, now: Timestamp, bytes: Bytes) -> Result<(), MultiError> {
        self.now = self.now.max(now);
        if self.fenced {
            return Ok(());
        }
        let Some(header) = peek_header(&bytes) else {
            self.metrics.malformed_packets += 1;
            return Ok(());
        };
        match self.router.lookup(header.cluster_id) {
            RouteTarget::Tombstone => {
                self.metrics.tombstone_drops += 1;
                Ok(())
            }
            RouteTarget::Unknown => {
                self.metrics.unknown_group_messages += 1;
                if self.unknown_actions.len() >= MAX_UNKNOWN_ACTIONS {
                    let _ = self.unknown_actions.pop_front();
                }
                self.unknown_actions.push_back(MultiAction::UnknownGroupMessage { header, bytes });
                Ok(())
            }
            RouteTarget::Known(group) => {
                let Some(slot) = self.slots.get_mut(&group) else {
                    return Ok(());
                };
                if slot.replica.is_fenced() {
                    return Ok(());
                }
                let rejected_before = slot.replica.metrics().messages_rejected;
                slot.replica.handle(now, Input::Message(bytes))?;
                if slot.replica.metrics().messages_rejected == rejected_before {
                    if header.commit_index <= MAX_NEXT_SLOT
                        && slot.replica.members().iter().any(|m| m.id == header.from)
                    {
                        slot.max_peer_commit = slot.max_peer_commit.max(header.commit_index);
                    }
                    slot.deferred_poll_at = None;
                }
                self.drain_group_actions(group);
                Ok(())
            }
        }
    }

    /// Marks `batch_id` durable and fans out `Persisted` + gated `then` sends to each live group
    /// (`FR-M4`), enforcing strict per-group FIFO persist acks (Scheme A).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownBatchId`] if `batch_id` is not in flight,
    /// [`MultiError::OutOfOrderPersist`] if any live unfenced entry's `persist_id` does not match
    /// that group's next expected `PersistId` (without consuming `batch_id`), or the first
    /// [`MultiError::Replica`] returned while completing the batch (continuing remaining groups).
    pub fn handle_persisted(&mut self, now: Timestamp, batch_id: BatchPersistId) -> Result<(), MultiError> {
        self.now = self.now.max(now);
        let Some(entries) = self.persist_table.peek(batch_id) else {
            return Err(MultiError::UnknownBatchId(batch_id));
        };
        let mut expected_by_group: BTreeMap<GroupId, u64> = BTreeMap::new();
        for entry in entries {
            let Some(slot) = self.slots.get(&entry.group) else {
                continue;
            };
            if slot.replica.is_fenced() {
                continue;
            }
            let expected = expected_by_group.entry(entry.group).or_insert(slot.next_persist_id);
            if entry.persist_id.0 != *expected {
                return Err(MultiError::OutOfOrderPersist {
                    group: entry.group,
                    expected: PersistId(*expected),
                    got: entry.persist_id,
                });
            }
            *expected = expected.saturating_add(1);
        }

        let Some(entries) = self.persist_table.complete(batch_id) else {
            return Err(MultiError::UnknownBatchId(batch_id));
        };
        let mut first_err: Option<MultiError> = None;
        for entry in entries {
            let group = entry.group;
            let Some(slot) = self.slots.get_mut(&group) else {
                // Group was removed since batch issuance: discard `then` sends cleanly.
                continue;
            };
            if slot.replica.is_fenced() {
                continue;
            }
            let priority = slot.priority;
            match slot.replica.handle(now, Input::Persisted(entry.persist_id)) {
                Ok(()) => {
                    slot.next_persist_id = slot.next_persist_id.saturating_add(1);
                    self.outbound.extend(group, entry.then, priority);
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(MultiError::Replica(e));
                    }
                }
            }
            self.settle(group);
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Reports storage failure for `batch_id`, fencing every live group in that batch (`FR-M4`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::UnknownBatchId`] if `batch_id` is not in flight.
    pub fn handle_storage_failed(
        &mut self,
        now: Timestamp,
        batch_id: BatchPersistId,
    ) -> Result<(), MultiError> {
        self.now = self.now.max(now);
        let Some(entries) = self.persist_table.complete(batch_id) else {
            return Err(MultiError::UnknownBatchId(batch_id));
        };
        for entry in entries {
            self.fence_slot(entry.group);
        }
        Ok(())
    }

    /// Fires timers due at or before `now` using the active-only timer set (`FR-M3`, `FR-M10`).
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::Replica`] if a group's `handle_timeout` fails unexpectedly.
    pub fn handle_timeout(&mut self, now: Timestamp) -> Result<(), MultiError> {
        self.now = self.now.max(now);
        if self.fenced {
            return Ok(());
        }
        let mut due_groups = Vec::new();
        while let Some(&(ts, group)) = self.timers.first() {
            if ts > now {
                break;
            }
            let _ = self.timers.pop_first();
            if let Some(slot) = self.slots.get_mut(&group) {
                slot.scheduled_deadline = None;
                due_groups.push(group);
            }
        }

        // Rotate due groups past `observer_poll_cursor` so deferred idle observer polls advance
        // round-robin and never starve higher `GroupId`s when backoff ties with `follow_interval`.
        due_groups.sort_unstable();
        let rot = due_groups.partition_point(|&g| g <= self.observer_poll_cursor);
        due_groups.rotate_left(rot);

        let mut idle_observer_polls = 0usize;
        let mut first_err: Option<MultiError> = None;
        for group in due_groups {
            let defer = self.slots.get(&group).is_some_and(|slot| {
                !slot.replica.is_fenced()
                    && slot.is_observer()
                    && !slot.has_urgent_observer_work()
                    && idle_observer_polls >= self.cfg.max_observer_polls_per_tick
            });
            if defer {
                if let Some(slot) = self.slots.get_mut(&group) {
                    slot.deferred_poll_at = Some(now.after(self.cfg.observer_poll_backoff_ns));
                    self.metrics.observer_polls_deferred += 1;
                }
                self.sync_group_accounting(group);
                continue;
            }
            if let Some(slot) = self.slots.get_mut(&group) {
                if slot.replica.is_fenced() {
                    self.sync_group_accounting(group);
                    continue;
                }
                if slot.is_observer() && !slot.has_urgent_observer_work() {
                    idle_observer_polls += 1;
                    self.observer_poll_cursor = group;
                }
                if let Err(e) = slot.replica.handle_timeout(now)
                    && first_err.is_none()
                {
                    first_err = Some(MultiError::Replica(e));
                }
            }
            self.settle(group);
        }
        first_err.map_or(Ok(()), Err)
    }
}
