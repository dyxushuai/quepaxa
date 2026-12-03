//! Model-checking inspection, boundary invariant checks, and test-only accessors for [`LogState`].

#[cfg(test)]
use alloc::collections::BTreeSet;
#[cfg(any(test, feature = "model"))]
use alloc::format;
#[cfg(any(test, feature = "model"))]
use alloc::string::String;
#[cfg(any(test, feature = "model"))]
use alloc::vec::Vec;
#[cfg(test)]
use bytes::Bytes;

#[cfg(any(test, feature = "model"))]
use super::LogState;
#[cfg(feature = "model")]
use crate::proposal::Proposal;
#[cfg(test)]
use crate::proposal::Proposal as TestProposal;
#[cfg(test)]
use crate::recorder::Register;
#[cfg(test)]
use crate::schedule::{BatchKind, Schedule};
#[cfg(any(test, feature = "model"))]
use crate::types::{NodeId, Slot};

#[cfg(feature = "model")]
impl LogState {
    pub(in crate::replica) fn record_decided_step(&mut self, slot: Slot, proposal: &Proposal, step: u32) {
        self.decided_steps.insert(slot, (proposal.clone(), step));
    }

    pub(in crate::replica) fn register_views(&self) -> Vec<(u64, crate::inspect::RegisterView)> {
        self.registers.iter().map(|(s, r)| (s.0, r.into())).collect()
    }

    pub(in crate::replica) fn decided_here_views(&self) -> Vec<(u64, crate::inspect::ProposalView, u32)> {
        self.decided_steps.iter().map(|(s, (p, step))| (s.0, p.into(), *step)).collect()
    }

    pub(in crate::replica) fn decided_views(&self) -> Vec<(u64, crate::inspect::ProposalView)> {
        self.log.iter().map(|(s, d)| (s.0, d.view())).collect()
    }

    pub(in crate::replica) fn observe_from<E>(
        &self,
        min_slot: u64,
        mut visit: impl FnMut(crate::inspect::Observation) -> Result<(), E>,
    ) -> Result<(), E> {
        for (s, d) in self.log.range(Slot(min_slot)..) {
            visit(crate::inspect::Observation::Decided(s.0, d.view()))?;
        }
        for (s, (p, step)) in self.decided_steps.range(Slot(min_slot)..) {
            visit(crate::inspect::Observation::DecidedHere(s.0, p.into(), *step))?;
        }
        for (s, r) in &self.registers {
            visit(crate::inspect::Observation::Register(s.0, r.into()))?;
        }
        Ok(())
    }

    pub(in crate::replica) fn register_view(&self, slot: u64) -> Option<crate::inspect::RegisterView> {
        self.registers.get(&Slot(slot)).map(Into::into)
    }
}

#[cfg(any(test, feature = "model"))]
impl LogState {
    pub(in crate::replica) fn check_invariants(&self, me: NodeId) -> Result<(), String> {
        let floor = self.floor();
        if floor > self.watermarks.emitted || self.watermarks.emitted > self.watermarks.committed {
            return Err(format!(
                "L1: watermarks out of order: floor={floor} emitted={} committed={}",
                self.watermarks.emitted, self.watermarks.committed
            ));
        }
        if floor > self.watermarks.held || self.watermarks.held > self.watermarks.committed {
            return Err(format!(
                "L1: held watermark out of order: floor={floor} held={} committed={}",
                self.watermarks.held, self.watermarks.committed
            ));
        }
        if self.log.keys().next().is_some_and(|s| s.0 < floor) {
            return Err(format!("L2: decided log retains slot below floor {floor}"));
        }
        if self.registers.keys().next().is_some_and(|s| s.0 < floor) {
            return Err(format!("L2: registers retain slot below floor {floor}"));
        }
        for slot in floor..self.watermarks.committed {
            if !self.log.contains_key(&Slot(slot)) {
                return Err(format!(
                    "L3: missing decided slot {slot} below committed {}",
                    self.watermarks.committed
                ));
            }
        }
        if !self.applied_schedule.fits(self.watermarks.emitted) {
            return Err(format!("L4: applied_schedule does not fit emitted {}", self.watermarks.emitted));
        }
        if !self.schedule.fits(self.watermarks.committed) {
            return Err(format!("L4: schedule does not fit committed {}", self.watermarks.committed));
        }
        if !self.was_member && (self.schedule.knows(me) || !self.registers.is_empty()) {
            return Err(format!("L5: was_member false despite membership or registers for n{}", me.0));
        }
        Ok(())
    }
}

#[cfg(test)]
impl LogState {
    pub(in crate::replica) fn applied_schedule(&self) -> &Schedule {
        &self.applied_schedule
    }

    pub(in crate::replica) fn decision_value(&self, slot: Slot) -> Option<&Bytes> {
        self.log.get(&slot).map(|d| &d.proposal.value)
    }

    pub(in crate::replica) fn decision_proposal(&self, slot: Slot) -> Option<&TestProposal> {
        self.log.get(&slot).map(|d| &d.proposal)
    }

    pub(in crate::replica) fn log_entries(&self) -> impl Iterator<Item = (Slot, &TestProposal)> + '_ {
        self.log.iter().map(|(&s, d)| (s, &d.proposal))
    }

    pub(in crate::replica) fn register(&self, slot: Slot) -> Option<&Register> {
        self.registers.get(&slot)
    }

    pub(in crate::replica) fn register_slots(&self) -> BTreeSet<u64> {
        self.registers.keys().map(|s| s.0).collect()
    }

    pub(in crate::replica) fn log_slots(&self) -> BTreeSet<u64> {
        self.log.keys().map(|s| s.0).collect()
    }

    pub(in crate::replica) fn clear_registers_for_test(&mut self) {
        self.registers.clear();
    }

    pub(in crate::replica) fn set_schedule_for_test(&mut self, schedule: Schedule) {
        self.applied_schedule = schedule.clone();
        self.schedule = schedule;
    }

    pub(in crate::replica) fn set_applied_schedule_for_test(&mut self, schedule: Schedule) {
        self.applied_schedule = schedule;
    }

    pub(in crate::replica) fn observe_schedule_for_test(
        &mut self,
        slot: Slot,
        origin: NodeId,
        batch: BatchKind,
    ) {
        self.schedule.observe(slot, origin, batch);
    }

    pub(in crate::replica) fn reconfigure_for_test(
        &mut self,
        slot: Slot,
        base: u64,
        order: Vec<NodeId>,
    ) -> bool {
        self.schedule.reconfigure(slot, base, order).is_some()
    }

    pub(in crate::replica) fn seed_committed_for_test(&mut self, committed: u64) {
        self.watermarks.committed = committed;
    }

    pub(in crate::replica) fn seed_emitted_for_test(&mut self, emitted: u64) {
        self.watermarks.emitted = emitted;
        self.watermarks.held = self.watermarks.held.max(emitted);
        self.watermarks.committed = self.watermarks.committed.max(emitted);
    }
}
