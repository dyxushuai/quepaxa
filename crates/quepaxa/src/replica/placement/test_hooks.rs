use alloc::vec::Vec;

use super::{Exclusion, Led, Placement, ProbeSchedule, Target, Tenure};
use crate::types::{NodeId, ProposalId, Timestamp};

impl Placement {
    pub(in crate::replica) fn moving(&self) -> Option<ProposalId> {
        self.policy.moving()
    }

    pub(in crate::replica) fn target(&self) -> Option<Target> {
        self.policy.target()
    }

    pub(in crate::replica) fn tenure(&self) -> Tenure {
        self.policy.tenure()
    }

    pub(in crate::replica) fn changed_at(&self) -> Option<Timestamp> {
        self.policy.changed_at()
    }

    pub(in crate::replica) fn exclusion(&self, member: NodeId) -> Option<Exclusion> {
        self.policy.exclusion(member)
    }

    pub(in crate::replica) fn led(&self, member: NodeId) -> Option<Led> {
        self.policy.led(member)
    }

    pub(in crate::replica) fn rate(&self, origin: NodeId) -> Option<u64> {
        self.rates.get(&origin).copied()
    }

    pub(in crate::replica) fn rates_sum(&self) -> u64 {
        self.rates.values().sum()
    }

    pub(in crate::replica) fn write_counts(&self) -> Vec<(u32, u64)> {
        self.writes.iter().map(|(n, c)| (n.0, *c)).collect()
    }

    pub(in crate::replica) fn has_state(&self) -> bool {
        !self.rtt.is_empty() || !self.tables.is_empty() || !self.writes.is_empty()
    }

    pub(in crate::replica) fn tail(&self) -> Option<u64> {
        self.latency.last_tail
    }

    pub(in crate::replica) fn latency_state(&self) -> (&[u64], u64) {
        (&self.latency.samples, self.latency.stride)
    }

    pub(in crate::replica) fn awaiting(&self, member: NodeId) -> &[u64] {
        self.awaiting.get(&member).map_or(&[], Vec::as_slice)
    }

    pub(in crate::replica) fn table(&self, member: NodeId) -> Option<&(Vec<(NodeId, u64)>, Timestamp)> {
        self.tables.get(&member)
    }

    pub(in crate::replica) fn observed(&self, member: NodeId) -> Option<(u64, Timestamp)> {
        self.observed.get(&member).copied()
    }

    pub(in crate::replica) fn seed_rtt(&mut self, member: NodeId, rtt_ns: u64, at: Timestamp) {
        self.rtt.insert(member, (rtt_ns, at));
    }

    pub(in crate::replica) fn seed_table(
        &mut self,
        member: NodeId,
        table: Vec<(NodeId, u64)>,
        at: Timestamp,
    ) {
        self.tables.insert(member, (table, at));
    }

    pub(in crate::replica) fn seed_observed(&mut self, member: NodeId, commit_ns: u64, at: Timestamp) {
        self.observed.insert(member, (commit_ns, at));
    }

    pub(in crate::replica) fn seed_writes(
        &mut self,
        now: Timestamp,
        writes: impl IntoIterator<Item = (NodeId, u64)>,
    ) {
        self.writes = writes.into_iter().collect();
        self.probing = ProbeSchedule::Active { last_write: now, next_probe: now };
    }

    pub(in crate::replica) fn seed_awaiting(&mut self, member: NodeId, sents: impl IntoIterator<Item = u64>) {
        self.awaiting.entry(member).or_default().extend(sents);
    }

    pub(in crate::replica) fn seed_led(&mut self, member: NodeId, led: Led) {
        self.policy.insert_led(member, led);
    }

    pub(in crate::replica) fn seed_exclusion(&mut self, member: NodeId, exclusion: Exclusion) {
        self.policy.insert_exclusion(member, exclusion);
    }

    pub(in crate::replica) fn force_close_round(
        &mut self,
        now: Timestamp,
        me: NodeId,
        hold: u64,
        members: &[NodeId],
    ) {
        self.close_round(now, me, hold, members);
    }

    pub(in crate::replica) fn force_active(&mut self, now: Timestamp) {
        self.probing = ProbeSchedule::Active { last_write: now, next_probe: now };
    }
}
