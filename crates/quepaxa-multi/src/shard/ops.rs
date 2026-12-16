//! Hot-path proposal, read barrier, message routing, persist ack, timer, and window operations.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;
use quepaxa::{Input, PersistId, ProposalId, Replica, Timestamp, peek_header};

use super::{GroupSlot, MultiAction, MultiShard};
use crate::routing::RouteTarget;
use crate::types::{BatchPersistId, GroupId, GroupPriority, MultiError};
use crate::window::WindowCoordinator;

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
        if self.fenced {
            return Err(MultiError::Fenced);
        }
        self.now = self.now.max(now);
        let slot = self.slots.get_mut(&group).ok_or(MultiError::UnknownGroup(group))?;
        if slot.replica.is_fenced() {
            return Err(MultiError::Fenced);
        }
        gate.check(slot, group)?;
        Ok(slot)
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
        let max_group_props = self.cfg.max_group_outstanding_proposals;
        let max_group_bytes = self.cfg.max_group_outstanding_bytes;
        let (group_busy, check_shard_busy) = {
            let slot = self.admit(now, group, Gate::NotMerging)?;
            let g_busy = slot.in_flight_props.len() >= max_group_props
                || slot.outstanding_bytes.saturating_add(payload_len as u64) > max_group_bytes;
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
        let slot = self.slots.get_mut(&group).ok_or(MultiError::UnknownGroup(group))?;
        let id = slot.replica.propose(now, payload)?;
        self.finish_proposal(group, id, payload_len);
        Ok(id)
    }

    /// Submits a batch of `(GroupId, Bytes)` proposals (`FR-M13`), grouping writes per group so
    /// each group pumps, flushes, and drains actions once per batch instead of once per entry.
    pub fn propose_batch(
        &mut self,
        now: Timestamp,
        items: impl IntoIterator<Item = (GroupId, Bytes)>,
    ) -> Vec<Result<ProposalId, MultiError>> {
        let items: Vec<(GroupId, Bytes)> = items.into_iter().collect();
        if items.len() <= 1 {
            return items.into_iter().map(|(g, p)| self.propose(now, g, p)).collect();
        }
        let mut results: Vec<Result<ProposalId, MultiError>> =
            alloc::vec![Err(MultiError::Fenced); items.len()];
        let mut by_group: BTreeMap<GroupId, Vec<(usize, Bytes)>> = BTreeMap::new();
        for (idx, (group, payload)) in items.into_iter().enumerate() {
            by_group.entry(group).or_default().push((idx, payload));
        }
        for (group, group_items) in by_group {
            self.propose_group_batch(now, group, group_items, &mut results);
        }
        results
    }

    fn propose_group_batch(
        &mut self,
        now: Timestamp,
        group: GroupId,
        group_items: Vec<(usize, Bytes)>,
        results: &mut [Result<ProposalId, MultiError>],
    ) {
        let (check_shard, mut g_props, mut g_bytes) = match self.admit(now, group, Gate::NotMerging) {
            Ok(s) => (s.priority == GroupPriority::Normal, s.in_flight_props.len(), s.outstanding_bytes),
            Err(e) => {
                group_items.into_iter().for_each(|(idx, _)| results[idx] = Err(e));
                return;
            }
        };
        let n = group_items.len();
        let (mut idxs, mut payloads, mut lens) =
            (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
        let (mut s_props, mut s_bytes) = (self.shard_outstanding_proposals, self.shard_outstanding_bytes);
        for (idx, payload) in group_items {
            let plen = payload.len();
            if g_props >= self.cfg.max_group_outstanding_proposals
                || g_bytes.saturating_add(plen as u64) > self.cfg.max_group_outstanding_bytes
            {
                self.metrics.group_busy_rejects += 1;
                results[idx] = Err(MultiError::GroupBusy(group));
            } else if check_shard
                && (s_props >= self.cfg.max_shard_outstanding_proposals
                    || s_bytes.saturating_add(plen as u64) > self.cfg.max_shard_outstanding_bytes)
            {
                self.metrics.shard_busy_rejects += 1;
                results[idx] = Err(MultiError::ShardBusy);
            } else {
                (g_props, g_bytes) = (g_props + 1, g_bytes.saturating_add(plen as u64));
                (s_props, s_bytes) = (s_props + 1, s_bytes.saturating_add(plen as u64));
                idxs.push(idx);
                lens.push(plen);
                payloads.push(payload);
            }
        }
        if payloads.is_empty() {
            return;
        }
        let Some(slot) = self.slots.get_mut(&group) else { return };
        let batch_res = match slot.replica.propose_batch(now, payloads) {
            Ok(res) => res,
            Err(e) => {
                idxs.into_iter().for_each(|idx| results[idx] = Err(MultiError::Replica(e)));
                return;
            }
        };
        let (mut acc_p, mut acc_b) = (0usize, 0u64);
        for ((idx, plen), res) in idxs.into_iter().zip(lens).zip(batch_res) {
            results[idx] = res.map_err(MultiError::Replica).inspect(|&id| {
                slot.in_flight_props.insert(id, plen);
                slot.outstanding_bytes = slot.outstanding_bytes.saturating_add(plen as u64);
                acc_p += 1;
                acc_b = acc_b.saturating_add(plen as u64);
            });
        }
        self.shard_outstanding_proposals += acc_p;
        self.shard_outstanding_bytes = self.shard_outstanding_bytes.saturating_add(acc_b);
        self.settle(group);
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
                    slot.max_peer_commit = slot.max_peer_commit.max(header.commit_index);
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
                    self.outbound.extend(entry.then, priority);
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
        let (allocs, saturated) = WindowCoordinator::allocate(&active, total_budget);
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
