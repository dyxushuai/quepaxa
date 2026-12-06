//! Timing-free safety core of [`Replica`](super::Replica): recorder registers, decided log
//! prefix, ordered watermarks (`floor <= emitted <= held <= committed`), dual leader
//! schedules, commit-time deduplication, and snapshot compaction state (FR1–FR4).
//!
//! Nothing in this module reads a clock or `Timestamp` (`docs/design/axiomatic-design.md`).

mod inspect;
mod replay;
#[cfg(test)]
mod tests;
mod watermarks;

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;
use core::num::NonZeroU64;

use self::watermarks::{SnapshotFloor, Watermarks};
use crate::batch::{self, Kind};
use crate::dedup::Dedup;
use crate::durable::Record;
use crate::frame::Frame;
use crate::proposal::{Proposal, ValueKey};
use crate::recorder::{Register, Summary};
use crate::schedule::{BatchKind, Schedule};
use crate::types::{MAX_SLOT, MAX_STEP, NodeId, ProposalId, Slot};

pub(super) use replay::RecoveredLog;

#[cfg_attr(feature = "model", derive(Clone, Hash))]
struct Decision {
    proposal: Proposal,
    #[cfg(feature = "model")]
    digest: u64,
}

impl Decision {
    fn new(proposal: Proposal) -> Self {
        #[cfg(feature = "model")]
        let digest = crate::inspect::fast_hash64(&proposal.value);
        Self {
            proposal,
            #[cfg(feature = "model")]
            digest,
        }
    }

    #[cfg(feature = "model")]
    fn view(&self) -> crate::inspect::ProposalView {
        crate::inspect::ProposalView::with_digest(&self.proposal, self.digest)
    }
}

/// Classification of an incoming `RecordRequest` against `LogState`.
pub(super) enum RequestTarget {
    Compacted { through: Slot },
    AlreadyDecided { priority: u64, key: ValueKey },
    OutOfWindow,
    Active,
}

/// Result of recording a proposal in a slot's register.
pub(super) struct Recorded {
    pub(super) step_changed: bool,
    pub(super) record: Option<Frame>,
    pub(super) summary: Summary,
}

/// Outcome of [`LogState::catch_up_proposals`]: either compacted below `start` or ready.
pub(super) enum CatchUpSlots<'a> {
    Compacted { through: Slot },
    Ready(HeldProposals<'a>),
}

/// Contiguous decided proposals starting from a catch-up cursor up to `held`.
pub(super) struct HeldProposals<'a> {
    log: &'a BTreeMap<Slot, Decision>,
    next: u64,
    end: u64,
}

impl<'a> Iterator for HeldProposals<'a> {
    type Item = &'a Proposal;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next >= self.end {
            return None;
        }
        let d = self.log.get(&Slot(self.next))?;
        self.next += 1;
        Some(&d.proposal)
    }
}

/// Result of emitting one contiguous decided slot through `applied_schedule` and `dedup`.
pub(super) struct EmittedSlot {
    pub(super) reconfigured: Vec<(u64, Slot, Vec<NodeId>)>,
    pub(super) superseded: Vec<ProposalId>,
    pub(super) items: Vec<batch::Item>,
    pub(super) corrupt: bool,
}

/// Result of adopting a newer snapshot in [`LogState::install_snapshot`].
pub(super) struct InstalledSnapshot {
    pub(super) next: u64,
    pub(super) committed_advanced: bool,
}

/// Encapsulated timing-free safety state for one [`Replica`](super::Replica).
#[cfg_attr(feature = "model", derive(Clone, Hash))]
pub(super) struct LogState {
    registers: BTreeMap<Slot, Register>,
    log: BTreeMap<Slot, Decision>,
    watermarks: Watermarks,
    schedule: Schedule,
    applied_schedule: Schedule,
    dedup: Dedup,
    was_member: bool,
    #[cfg(feature = "model")]
    decided_steps: BTreeMap<Slot, (Proposal, u32)>,
}

impl LogState {
    pub(super) fn from_compacted(
        next: NonZeroU64,
        core_state: Bytes,
        schedule: Schedule,
        dedup: Dedup,
        was_member: bool,
    ) -> Self {
        Self {
            registers: BTreeMap::new(),
            log: BTreeMap::new(),
            watermarks: Watermarks::at_floor(SnapshotFloor::Compacted { next, core_state }),
            schedule: schedule.clone(),
            applied_schedule: schedule,
            dedup,
            was_member,
            #[cfg(feature = "model")]
            decided_steps: BTreeMap::new(),
        }
    }

    #[inline]
    pub(super) fn floor(&self) -> u64 {
        self.watermarks.floor()
    }

    #[inline]
    pub(super) fn emitted(&self) -> u64 {
        self.watermarks.emitted
    }

    #[inline]
    pub(super) fn held(&self) -> u64 {
        self.watermarks.held
    }

    #[inline]
    pub(super) fn committed(&self) -> u64 {
        self.watermarks.committed
    }

    pub(super) fn read_ready_slot(&self) -> Slot {
        Slot(self.watermarks.emitted.saturating_sub(1))
    }

    #[inline]
    pub(super) fn schedule(&self) -> &Schedule {
        &self.schedule
    }

    #[inline]
    pub(super) fn dedup(&self) -> &Dedup {
        &self.dedup
    }

    pub(super) fn was_member(&self) -> bool {
        self.was_member
    }

    #[inline]
    pub(super) fn is_member(&self, me: NodeId) -> bool {
        self.schedule.members(Slot(self.watermarks.committed)).contains(&me)
    }

    #[inline]
    pub(super) fn outside(&self, me: NodeId) -> bool {
        !self.schedule.members(Slot(self.schedule.epoch().1)).contains(&me)
    }

    #[inline]
    pub(super) fn leads_now(&self, me: NodeId) -> bool {
        self.schedule.leader(Slot(self.watermarks.committed)) == me
    }

    #[inline]
    pub(super) fn committed_members(&self) -> &[NodeId] {
        self.schedule.members(Slot(self.watermarks.committed))
    }

    pub(super) fn applied_members(&self) -> &[NodeId] {
        self.applied_schedule.members(Slot(self.watermarks.emitted))
    }

    #[inline]
    pub(super) fn committed_routing_order(&self) -> &[NodeId] {
        self.schedule.routing_order(Slot(self.watermarks.committed))
    }

    #[inline]
    pub(super) fn has_pending_reconfiguration(&self) -> bool {
        self.schedule.epoch().1 > self.watermarks.committed
    }

    pub(super) fn applied_leader_and_changed(&self) -> (NodeId, bool) {
        (self.applied_schedule.leader(Slot(self.watermarks.emitted)), self.applied_schedule.generation() > 0)
    }

    #[inline]
    pub(super) fn applied_epoch_and_position(&self, me: NodeId) -> (u64, u64) {
        let applied = Slot(self.watermarks.emitted);
        let (epoch, from) = self.applied_schedule.epoch();
        let effective = if from <= applied.0 { epoch } else { epoch - 1 };
        (effective, self.applied_schedule.position(me, applied))
    }

    #[inline]
    pub(super) fn applied_order_change(&self, applied: Slot) -> Option<(NodeId, NodeId, bool)> {
        let next = Slot(applied.0 + 1);
        if self.applied_schedule.members(applied) == self.applied_schedule.members(next) {
            return None;
        }
        let old = self.applied_schedule.leader(applied);
        let new = self.applied_schedule.leader(next);
        let decided = self.applied_schedule.epoch().1 == next.0;
        Some((old, new, decided))
    }

    /// First slot past every slot this replica holds state for (`registers`, `log`, `floor`).
    pub(super) fn high_water(&self) -> u64 {
        let past = |s: Option<&Slot>| s.map_or(0, |s| s.0.saturating_add(1));
        past(self.registers.last_key_value().map(|(s, _)| s))
            .max(past(self.log.last_key_value().map(|(s, _)| s)))
            .max(self.floor())
    }

    pub(super) fn is_slot_occupied(&self, slot: Slot) -> bool {
        self.log.contains_key(&slot) || self.registers.contains_key(&slot)
    }

    pub(super) fn contains_decided(&self, slot: Slot) -> bool {
        self.log.contains_key(&slot)
    }

    pub(super) fn has_decided_or_emitted(&self, slot: Slot) -> bool {
        slot.0 < self.watermarks.emitted || self.log.contains_key(&slot)
    }

    pub(super) fn is_valid_slot(&self, slot: Slot) -> bool {
        slot.0 <= MAX_SLOT
    }

    pub(super) fn missing_decided_info(&self, slot: Slot) -> Option<(NodeId, Bytes)> {
        self.log.get(&slot).map(|d| (d.proposal.key.origin, d.proposal.value.clone()))
    }

    pub(super) fn has_decided_at_or_above(&self, slot: u64) -> bool {
        self.log.last_key_value().is_some_and(|(&s, _)| s.0 >= slot)
    }

    #[inline]
    pub(super) fn can_learn(&self, slot: Slot) -> bool {
        slot.0 >= self.watermarks.emitted && slot.0 <= MAX_SLOT && !self.log.contains_key(&slot)
    }

    pub(super) fn register_value(&self, slot: Slot, key: ValueKey) -> Option<&Bytes> {
        let reg = self.registers.get(&slot)?;
        [&reg.first, &reg.agg, &reg.prev_agg].into_iter().flatten().find(|p| p.key == key).map(|p| &p.value)
    }

    #[inline]
    pub(super) fn register_count(&self) -> usize {
        self.registers.len()
    }

    #[inline]
    pub(super) fn log_count(&self) -> usize {
        self.log.len()
    }

    #[inline]
    pub(super) fn classify_request(&self, slot: Slot, step: u32, window: u64) -> Result<RequestTarget, ()> {
        if step > MAX_STEP || slot.0 > MAX_SLOT {
            return Err(());
        }
        let floor = self.floor();
        if slot.0 < floor {
            return Ok(RequestTarget::Compacted { through: Slot(floor - 1) });
        }
        if let Some(d) = self.log.get(&slot) {
            return Ok(RequestTarget::AlreadyDecided { priority: d.proposal.priority, key: d.proposal.key });
        }
        if slot.0 < self.watermarks.committed || slot.0 >= self.watermarks.committed + 4 * window {
            return Ok(RequestTarget::OutOfWindow);
        }
        Ok(RequestTarget::Active)
    }

    #[inline]
    pub(super) fn register_would_change(&self, slot: Slot, step: u32, proposal: &Proposal) -> bool {
        self.registers.get(&slot).is_none_or(|reg| reg.would_change(step, proposal))
    }

    #[inline]
    pub(super) fn record(&mut self, slot: Slot, step: u32, proposal: Proposal) -> Recorded {
        let reg = self.registers.entry(slot).or_default();
        let before = reg.step;
        let record = reg.record(step, proposal).then(|| Record::encode_recorder(slot, reg));
        let summary = reg.summary();
        Recorded { step_changed: summary.step != before, record, summary }
    }

    pub(super) fn retire_register(&mut self, slot: Slot) {
        self.registers.remove(&slot);
    }

    pub(super) fn catch_up_proposals(&self, start: Slot) -> CatchUpSlots<'_> {
        let floor = self.floor();
        if start.0 < floor {
            return CatchUpSlots::Compacted { through: Slot(floor - 1) };
        }
        CatchUpSlots::Ready(HeldProposals { log: &self.log, next: start.0, end: self.watermarks.held })
    }

    #[inline]
    pub(super) fn learn_slot(&mut self, slot: Slot, proposal: Proposal) {
        debug_assert!(self.can_learn(slot), "learn_slot precondition violated for {slot:?}");
        self.log.insert(slot, Decision::new(proposal));
    }

    #[inline]
    pub(super) fn advance_committed(&mut self, me: NodeId, mut on_slot: impl FnMut(Slot)) -> bool {
        let before = self.watermarks.committed;
        while let Some(d) = self.log.get(&Slot(self.watermarks.committed)) {
            let slot = Slot(self.watermarks.committed);
            on_slot(slot);
            let batch =
                if batch::is_hedge(&d.proposal.value) { BatchKind::Hedged } else { BatchKind::Normal };
            self.schedule.observe(slot, d.proposal.key.origin, batch);
            for (_, payload) in batch::changes(&d.proposal.value) {
                if let Some((base, order)) = crate::schedule::decode_change(&payload) {
                    self.schedule.reconfigure(slot, base, order);
                }
            }
            self.watermarks.advance_committed();
        }
        if self.schedule.knows(me) {
            self.was_member = true;
        }
        self.watermarks.committed > before
    }

    #[inline]
    pub(super) fn advance_held(
        &mut self,
        has_unready: bool,
        mut slot_ready: impl FnMut(&Bytes) -> bool,
    ) -> bool {
        let before = self.watermarks.held;
        if !has_unready {
            self.watermarks.set_held_to_committed();
        } else {
            while self.watermarks.held < self.watermarks.committed {
                let Some(d) = self.log.get(&Slot(self.watermarks.held)) else { break };
                if !slot_ready(&d.proposal.value) {
                    break;
                }
                self.watermarks.advance_held();
            }
        }
        self.watermarks.held > before
    }

    #[inline]
    pub(super) fn decided_summary(&self, slot: Slot) -> Option<(u64, ValueKey)> {
        self.log.get(&slot).map(|d| (d.proposal.priority, d.proposal.key))
    }

    #[inline]
    pub(super) fn peek_emittable(&self) -> Option<(Slot, ValueKey, &Bytes)> {
        let slot = Slot(self.watermarks.emitted);
        let d = self.log.get(&slot)?;
        Some((slot, d.proposal.key, &d.proposal.value))
    }

    #[inline]
    pub(super) fn emit_next(
        &mut self,
        me: NodeId,
        incarnation: u64,
        expand: impl FnOnce(&Bytes) -> Result<Vec<batch::Item>, ()>,
    ) -> Option<(Slot, ValueKey, EmittedSlot)> {
        let slot = Slot(self.watermarks.emitted);
        let d = self.log.get(&slot)?;
        let key = d.proposal.key;
        let expanded = expand(&d.proposal.value);
        let corrupt = expanded.is_err();
        let changes = corrupt.then(|| batch::changes(&d.proposal.value));
        let mut items = expanded.unwrap_or_default();
        let batch = if batch::is_hedge(&d.proposal.value) { BatchKind::Hedged } else { BatchKind::Normal };
        self.applied_schedule.observe(slot, key.origin, batch);

        let mut reconfigured = Vec::new();
        let mut superseded = Vec::new();
        let mut seen = Vec::new();
        let mut apply_change = |k: (NodeId, u64, ProposalId), payload: &Bytes| {
            if seen.contains(&k) {
                return;
            }
            seen.push(k);
            let (origin, item_inc, id) = k;
            let Some((base, order)) = crate::schedule::decode_change(payload) else { return };
            match self.applied_schedule.reconfigure(slot, base, order.clone()) {
                Some((epoch, from)) => reconfigured.push((epoch, Slot(from), order)),
                None if origin == me && item_inc == incarnation => superseded.push(id),
                None => {}
            }
        };
        if let Some(changes) = changes {
            for (k, payload) in changes {
                apply_change(k, &payload);
            }
        } else {
            for item in &items {
                if item.kind == Kind::Reconfigure {
                    apply_change(item.key(), &item.entry.payload);
                }
            }
        }
        items.retain(|i| self.dedup.first_time(i.entry.origin, i.entry.incarnation, i.entry.id));
        self.watermarks.advance_emitted();
        Some((slot, key, EmittedSlot { reconfigured, superseded, items, corrupt }))
    }
}
