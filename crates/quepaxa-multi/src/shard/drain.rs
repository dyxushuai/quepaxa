//! Action draining, staging buffers, dirty-queue round-robin flushing, and straggler detection.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use quepaxa::{Action, Slot};

use super::{GroupSlot, MultiAction, MultiShard};
use crate::types::{CompactReason, GroupId, GroupRole};

impl MultiShard {
    /// Drains 100% of `replica.poll_actions` into staging buffers so `Replica::actions` is always
    /// empty between calls (`Error::NotDrained` cannot occur).
    pub(crate) fn drain_group_actions(&mut self, group: GroupId) {
        self.drain_group_actions_with(group, None);
    }

    pub(crate) fn drain_group_actions_with(
        &mut self,
        group: GroupId,
        resolving_snapshot_through: Option<Slot>,
    ) {
        let mut raw = Vec::new();
        let mut emitted_commit_slots: BTreeSet<Slot> = BTreeSet::new();
        loop {
            raw.clear();
            let Some(slot) = self.slots.get_mut(&group) else {
                return;
            };
            slot.replica.poll_actions(&mut raw);
            if raw.is_empty() {
                break;
            }
            let priority = slot.priority;
            for action in raw.drain(..) {
                match action {
                    Action::Persist { id, records, then, mode } => {
                        let rec_bytes: u64 =
                            records.iter().fold(0u64, |acc, f| acc.saturating_add(f.len() as u64));
                        if let Some(s) = self.slots.get_mut(&group) {
                            if mode.is_replace() {
                                s.durable_bytes_since_compact = 0;
                            } else {
                                s.durable_bytes_since_compact =
                                    s.durable_bytes_since_compact.saturating_add(rec_bytes);
                            }
                        }
                        self.persist_table.push(group, id, records, then, mode);
                    }
                    Action::Send(out) => {
                        self.outbound.push(group, out, priority);
                    }
                    Action::Commit { slot: commit_slot, entries } => {
                        emitted_commit_slots.insert(commit_slot);
                        self.push_staged(group, MultiAction::Commit { group, slot: commit_slot, entries });
                    }
                    Action::Committed { id, slot: commit_slot } => {
                        self.release_in_flight_prop(group, id);
                        self.push_staged(group, MultiAction::Committed { group, id, slot: commit_slot });
                        let from_snapshot = resolving_snapshot_through.is_some_and(|t| commit_slot <= t)
                            && !emitted_commit_slots.contains(&commit_slot);
                        self.on_group_committed(group, id, commit_slot, from_snapshot);
                    }
                    Action::ReadReady { id, slot: read_slot } => {
                        if let Some(s) = self.slots.get_mut(&group) {
                            s.pending_reads.remove(&id);
                        }
                        self.push_staged(group, MultiAction::ReadReady { group, id, slot: read_slot });
                        self.on_group_read_ready(group, id, read_slot);
                    }
                    Action::SnapshotNeeded { peer, through } => {
                        self.push_staged(group, MultiAction::SnapshotNeeded { group, peer, through });
                    }
                    Action::Reconfigured { epoch, from, members } => {
                        if let Some(s) = self.slots.get_mut(&group) {
                            let is_member = s.replica.is_member();
                            s.role = if is_member { GroupRole::Voter } else { GroupRole::Observer };
                            s.was_member = is_member;
                            let new_wire = s.replica.wire_cluster_id();
                            if new_wire != s.wire_cluster_id {
                                self.router.update_route(group, s.wire_cluster_id, new_wire);
                                s.wire_cluster_id = new_wire;
                            }
                        }
                        self.push_staged(group, MultiAction::Reconfigured { group, epoch, from, members });
                    }
                    Action::Retired { epoch } => {
                        self.metrics.groups_retired += 1;
                        self.push_staged(group, MultiAction::GroupRetired { group, epoch });
                    }
                    Action::Dropped { id, reason } => {
                        self.release_in_flight_prop(group, id);
                        if let Some(s) = self.slots.get_mut(&group) {
                            s.pending_reads.remove(&id);
                        }
                        self.push_staged(group, MultiAction::Dropped { group, id, reason });
                        self.on_group_dropped(group, id, reason);
                    }
                    other => {
                        self.metrics.unknown_replica_actions += 1;
                        self.push_staged(group, MultiAction::Replica { group, action: other });
                    }
                }
            }
            self.maybe_advance_merge_drain(group);
        }
        if self.slots.get(&group).is_some_and(|s| s.replica.is_fenced()) {
            self.fence_slot(group);
        }
        self.check_straggler(group);
        self.sync_group_accounting(group);
    }

    pub(crate) fn push_staged(&mut self, group: GroupId, action: MultiAction) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        let was_empty = slot.staged_actions.is_empty();
        debug_assert_eq!(
            was_empty,
            !self.dirty.contains(&group),
            "dirty queue out of sync with staged_actions before push for group {}",
            group.0
        );
        slot.staged_actions.push_back(action);
        if was_empty {
            self.dirty.push_back(group);
        }
    }

    pub(crate) fn release_in_flight_prop(&mut self, group: GroupId, id: quepaxa::ProposalId) {
        if let Some(slot) = self.slots.get_mut(&group)
            && let Some(len) = slot.in_flight_props.remove(&id)
        {
            slot.outstanding_bytes = slot.outstanding_bytes.saturating_sub(len as u64);
            self.shard_outstanding_proposals = self.shard_outstanding_proposals.saturating_sub(1);
            self.shard_outstanding_bytes = self.shard_outstanding_bytes.saturating_sub(len as u64);
        }
    }

    fn check_straggler(&mut self, group: GroupId) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        if slot.replica.is_fenced() {
            return;
        }
        let emitted = slot.replica.emitted_index();
        if emitted == 0 {
            return;
        }
        let retained = slot.replica.metrics().retained_slots;
        let bytes = slot.durable_bytes_since_compact;
        let reason = if retained >= self.cfg.straggler_retained_slots {
            Some(CompactReason::RetainedSlots)
        } else if bytes >= self.cfg.straggler_durable_bytes {
            Some(CompactReason::DurableBytes)
        } else {
            None
        };
        let Some(reason) = reason else {
            return;
        };
        let cooldown_ok =
            slot.last_compact_rec_at.is_none_or(|t| t.after(self.cfg.straggler_cooldown_ns) <= self.now);
        if !cooldown_ok {
            return;
        }
        slot.last_compact_rec_at = Some(self.now);
        self.metrics.straggler_recommendations += 1;
        let through = Slot(emitted - 1);
        self.push_staged(
            group,
            MultiAction::RecommendCompact {
                group,
                through,
                retained_slots: retained,
                durable_bytes: bytes,
                reason,
            },
        );
    }

    /// Updates `active_groups` and the active-only timer entry for `group` in `O(log A)`.
    pub(crate) fn sync_group_accounting(&mut self, group: GroupId) {
        let Some(slot) = self.slots.get_mut(&group) else {
            return;
        };
        let is_member = slot.replica.is_member();
        if !slot.was_member && is_member {
            slot.role = GroupRole::Voter;
        }
        slot.was_member = is_member;
        let new_active = !slot.replica.is_idle();
        if new_active != slot.active {
            slot.active = new_active;
            if new_active {
                self.active_groups += 1;
            } else {
                self.active_groups = self.active_groups.saturating_sub(1);
            }
            self.metrics.active_groups = self.active_groups as u64;
        }
        Self::sync_slot_timer(slot, &mut self.timers);
    }

    pub(crate) fn sync_slot_timer(
        slot: &mut GroupSlot,
        timers: &mut alloc::collections::BTreeSet<(quepaxa::Timestamp, GroupId)>,
    ) {
        let new_dl = slot.effective_deadline();
        if new_dl != slot.scheduled_deadline {
            if let Some(old_dl) = slot.scheduled_deadline.take() {
                timers.remove(&(old_dl, slot.id));
            }
            if let Some(dl) = new_dl {
                timers.insert((dl, slot.id));
                slot.scheduled_deadline = Some(dl);
            }
        }
        debug_assert_eq!(slot.scheduled_deadline.is_some(), new_dl.is_some());
    }

    /// Drains ready actions into `out` in causal order:
    /// `PersistBatch` first, then priority-ordered `OutboundBatch`es (`High` before `Normal`),
    /// then unknown-group notifications, then round-robin per-group actions bounded by
    /// `max_ops_per_group_turn`.
    pub fn poll_actions(&mut self, out: &mut Vec<MultiAction>) {
        while let Some(batch) = self.persist_table.take_batch(self.cfg.max_persist_batch_bytes) {
            self.metrics.persist_batches += 1;
            self.metrics.persist_groups_coalesced += batch.groups.len() as u64;
            self.metrics.persist_records_coalesced += batch.total_records() as u64;
            out.push(MultiAction::Persist(batch));
        }

        for batch in self.outbound.drain() {
            self.metrics.outbound_batches += 1;
            self.metrics.outbound_frames_coalesced += batch.frames.len() as u64;
            out.push(MultiAction::SendBatch(batch));
        }

        while let Some(action) = self.unknown_actions.pop_front() {
            out.push(action);
        }
        while let Some(action) = self.detached_actions.pop_front() {
            out.push(action);
        }

        let turns = self.dirty.len();
        let budget = self.cfg.max_ops_per_group_turn;
        for _ in 0..turns {
            let Some(group) = self.dirty.pop_front() else {
                break;
            };
            let Some(slot) = self.slots.get_mut(&group) else {
                continue;
            };
            let mut drained = 0usize;
            while drained < budget {
                let Some(action) = slot.staged_actions.pop_front() else {
                    break;
                };
                if let MultiAction::Commit { slot: commit_slot, .. } = &action {
                    slot.delivered_emitted = slot.delivered_emitted.max(commit_slot.0 + 1);
                }
                out.push(action);
                drained += 1;
            }
            if !slot.staged_actions.is_empty() {
                self.dirty.push_back(group);
            }
            debug_assert_eq!(
                slot.staged_actions.is_empty(),
                !self.dirty.contains(&group),
                "dirty queue out of sync with staged_actions after poll_actions for group {}",
                group.0
            );
        }
    }
}
