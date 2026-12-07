//! Leader placement: round-trip probing, write-rate and commit-tail measurement, candidate
//! cost ranking, and the tenure/hysteresis policy (`placement/policy.rs`).
//!
//! With `Config::placement`, a member probes every other member of the epoch in force once a
//! `PROBE_INTERVAL` while writes are being applied: an `RttProbe` carries its clock, its own
//! smoothed round trips, and its 90th-percentile commit latency; the receiver echoes the
//! clock in an `RttReply` and retains the table, so the leader holds every member's view.
//! Probing stops `ACTIVE_FOR` after the last write is applied, so an idle cluster goes
//! quiet, and starts again with the next write. Nothing here is persisted: a restarted
//! replica measures afresh.

mod policy;
mod ranking;

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

pub(super) use policy::PROBE_INTERVAL;
pub(super) use policy::Periods;
#[cfg(test)]
pub(super) use policy::{Exclusion, Led, Policy, Target, Tenure, WRITE_FLOOR};
use ranking::RttView;

use crate::batch::{Entry, Item, Kind};
use crate::codec::Body;
use crate::types::{NodeId, ProposalId, Timestamp};

/// A round trip or table older than this is unknown.
pub(super) const FRESH_FOR: u64 = 4 * PROBE_INTERVAL;
/// Own commit latencies kept per probe round for its percentile: past this, every other one
/// is dropped and half as many are kept from then on, so the samples span the whole round.
const LATENCY_SAMPLES: usize = 1024;
/// Probing stops this long after the last write is applied.
pub(super) const ACTIVE_FOR: u64 = 4 * PROBE_INTERVAL;

/// Explicit lifecycle for round-trip probing: idle until an application entry is applied,
/// then probing once per `PROBE_INTERVAL` until `ACTIVE_FOR` elapses after the last write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
enum ProbeSchedule {
    #[default]
    Idle,
    Active {
        last_write: Timestamp,
        next_probe: Timestamp,
    },
}

impl ProbeSchedule {
    fn next_probe(self) -> Option<Timestamp> {
        match self {
            ProbeSchedule::Idle => None,
            ProbeSchedule::Active { next_probe, .. } => Some(next_probe),
        }
    }

    fn note_write(&mut self, now: Timestamp) {
        *self = match *self {
            ProbeSchedule::Idle => ProbeSchedule::Active { last_write: now, next_probe: now },
            ProbeSchedule::Active { next_probe, .. } => ProbeSchedule::Active { last_write: now, next_probe },
        };
    }

    fn advance(&mut self, now: Timestamp) -> bool {
        let ProbeSchedule::Active { last_write, next_probe } = *self else {
            return false;
        };
        if next_probe > now {
            return false;
        }
        if now.0.saturating_sub(last_write.0) > ACTIVE_FOR {
            *self = ProbeSchedule::Idle;
            return false;
        }
        *self = ProbeSchedule::Active { last_write, next_probe: now.after(PROBE_INTERVAL) };
        true
    }
}

/// Strided reservoir of own commit latencies (nanoseconds) for one probe round's p90 tail.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "model", derive(Hash))]
struct LatencySampler {
    samples: Vec<u64>,
    seen: u64,
    stride: u64,
    last_tail: Option<u64>,
}

impl LatencySampler {
    fn new() -> Self {
        Self { samples: Vec::new(), seen: 0, stride: 1, last_tail: None }
    }

    fn record(&mut self, ns: u64) {
        self.seen += 1;
        if !(self.seen - 1).is_multiple_of(self.stride) {
            return;
        }
        self.samples.push(ns);
        if self.samples.len() >= LATENCY_SAMPLES {
            let mut i = 0;
            self.samples.retain(|_| {
                i += 1;
                i % 2 == 1
            });
            self.stride *= 2;
        }
    }

    fn close_round(&mut self) -> Option<u64> {
        let mut l = core::mem::take(&mut self.samples);
        (self.seen, self.stride) = (0, 1);
        // A round without own commits measures nothing: an older tail would be reported, and
        // counted under whoever leads now, as if fresh.
        self.last_tail = (!l.is_empty()).then(|| {
            l.sort_unstable();
            l[(l.len() - 1) * 9 / 10]
        });
        self.last_tail
    }
}

/// Smoothed round trips reported by one peer at a given timestamp.
pub(super) type PeerTables = BTreeMap<NodeId, (Vec<(NodeId, u64)>, Timestamp)>;

/// Inputs to one probe/evaluation tick of [`Placement`].
pub(super) struct TickInput<'a> {
    pub(super) now: Timestamp,
    pub(super) me: NodeId,
    pub(super) incarnation: u64,
    pub(super) periods: Periods,
    pub(super) applied_members: &'a [NodeId],
    pub(super) committed_order: &'a [NodeId],
    pub(super) may_move: bool,
    pub(super) probe_peers: bool,
}

/// Incoming `Body::RttProbe` fields delivered to [`Placement::on_rtt_probe`].
pub(super) struct RttProbeInput {
    pub(super) incarnation: u64,
    pub(super) sent: u64,
    pub(super) commit: u64,
    pub(super) table: Vec<(NodeId, u64)>,
}

/// Outputs emitted by [`Placement::tick`] for `Replica` to dispatch.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct TickOutput {
    pub(super) probes: Vec<(NodeId, Body)>,
    pub(super) move_order: Option<Vec<NodeId>>,
}

/// Standalone leader-placement state: probing, latency/rate tracking, ranking, and policy.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(super) struct Placement {
    /// Smoothed round trip to each member, in nanoseconds, and when it was last sampled.
    rtt: BTreeMap<NodeId, (u64, Timestamp)>,
    /// Send times of the probes each member has not answered yet, oldest first, as many as
    /// fit in `FRESH_FOR` (a round trip longer than `PROBE_INTERVAL` is still measured).
    awaiting: BTreeMap<NodeId, Vec<u64>>,
    /// Each member's latest round-trip table, from its probes, and when it arrived.
    tables: PeerTables,
    latency: LatencySampler,
    /// Each member's 90th-percentile commit latency of its own entries over its last probe
    /// round, from its probes, and when it arrived.
    observed: BTreeMap<NodeId, (u64, Timestamp)>,
    /// Application entries applied per origin since the last probe round.
    writes: BTreeMap<NodeId, u64>,
    /// Smoothed writes per probe round, per origin, times eight.
    rates: BTreeMap<NodeId, u64>,
    probing: ProbeSchedule,
    policy: policy::Policy,
}

pub(super) fn fresh(at: Timestamp, now: Timestamp) -> bool {
    now.0.saturating_sub(at.0) <= FRESH_FOR
}

impl Placement {
    /// Nothing measured yet; `leader` leads from `now`.
    pub(super) fn new(now: Timestamp, leader: NodeId) -> Self {
        Self {
            rtt: BTreeMap::new(),
            awaiting: BTreeMap::new(),
            tables: BTreeMap::new(),
            latency: LatencySampler::new(),
            observed: BTreeMap::new(),
            writes: BTreeMap::new(),
            rates: BTreeMap::new(),
            probing: ProbeSchedule::Idle,
            policy: policy::Policy::new(now, leader),
        }
    }

    #[inline]
    pub(super) fn next_probe_at(&self) -> Option<Timestamp> {
        self.probing.next_probe()
    }

    /// The smoothed round trip to `member`, if sampled recently.
    pub(super) fn fresh_rtt(&self, now: Timestamp, member: NodeId) -> Option<u64> {
        self.rtt.get(&member).filter(|(_, at)| fresh(*at, now)).map(|(rtt, _)| *rtt)
    }

    /// Counts applied application entries by origin and keeps probing while they flow.
    #[inline]
    pub(super) fn record_writes(&mut self, now: Timestamp, items: &[Item]) {
        let mut any = false;
        for Item { entry: Entry { origin, .. }, kind } in items {
            if *kind == Kind::App {
                *self.writes.entry(*origin).or_default() += 1;
                any = true;
            }
        }
        if any {
            self.probing.note_write(now);
        }
    }

    /// Keeps an own entry's commit latency for this round's percentile.
    #[inline]
    pub(super) fn record_commit_latency(&mut self, ns: u64) {
        self.latency.record(ns);
    }

    pub(super) fn on_rtt_probe(
        &mut self,
        now: Timestamp,
        from: NodeId,
        mut probe: RttProbeInput,
        members: &[NodeId],
    ) -> Option<Body> {
        if !members.contains(&from) {
            return None;
        }
        probe.table.retain(|(n, _)| members.contains(n));
        self.tables.insert(from, (probe.table, now));
        if probe.commit > 0 {
            self.observed.insert(from, (probe.commit, now));
        } else {
            self.observed.remove(&from);
        }
        Some(Body::RttReply { incarnation: probe.incarnation, sent: probe.sent })
    }

    pub(super) fn on_rtt_reply(
        &mut self,
        now: Timestamp,
        local_incarnation: u64,
        from: NodeId,
        incarnation: u64,
        sent: u64,
    ) {
        // A previous incarnation's probe may share a send time with this one's: a host may
        // start its clock over on restart.
        if incarnation != local_incarnation || sent > now.0 {
            return;
        }
        let Some(probes) = self.awaiting.get_mut(&from) else { return };
        let Some(i) = probes.iter().position(|&s| s == sent) else { return };
        probes.drain(..=i);
        self.record_rtt_sample(from, now, now.0 - sent);
    }

    fn record_rtt_sample(&mut self, peer: NodeId, now: Timestamp, sample: u64) {
        // An average not sampled for a while says nothing about the path now: start over.
        match self.rtt.get_mut(&peer) {
            Some((avg, at)) if fresh(*at, now) => {
                *avg = *avg - *avg / 8 + sample / 8;
                *at = now;
            }
            _ => {
                self.rtt.insert(peer, (sample, now));
            }
        }
    }

    pub(super) fn note_rtt(&mut self, now: Timestamp, peer: NodeId, rtt_ns: u64) {
        if !self.rtt.get(&peer).is_some_and(|(_, prev_at)| *prev_at > now) {
            self.record_rtt_sample(peer, now, rtt_ns);
        }
    }

    pub(super) fn quorum_rtt_estimate(&self, now: Timestamp, me: NodeId, members: &[NodeId]) -> Option<u64> {
        self.rtt_view(now, me).quorum_rtt_estimate(members)
    }

    #[inline]
    pub(super) fn on_order_applied(
        &mut self,
        now: Timestamp,
        hold: u64,
        old: NodeId,
        new: NodeId,
        decided: bool,
    ) {
        self.policy.on_order_applied(now, hold, old, new, decided);
    }

    pub(super) fn on_restart(&mut self, now: Timestamp, leader: NodeId, changed: bool) {
        self.policy.on_restart(now, leader, changed);
    }

    pub(super) fn on_submitted(&mut self, id: ProposalId) {
        self.policy.on_submitted(id);
    }

    #[inline]
    pub(super) fn on_resolved(&mut self, id: ProposalId) -> bool {
        self.policy.on_resolved(id)
    }

    pub(super) fn fence(&mut self) -> Option<ProposalId> {
        let moving = self.policy.moving();
        if let Some(id) = moving {
            self.policy.on_resolved(id);
        }
        moving
    }

    pub(super) fn placed_order(
        &self,
        now: Timestamp,
        me: NodeId,
        in_force: &[NodeId],
        members: &[NodeId],
    ) -> Vec<NodeId> {
        self.rtt_view(now, me).placed_order(&self.policy, in_force, members)
    }

    /// Runs one probe/evaluation round if due; returns probes to send and a proposed leader
    /// order if the policy decided to move.
    pub(super) fn tick(&mut self, input: TickInput<'_>) -> TickOutput {
        if !self.probing.advance(input.now) {
            return TickOutput::default();
        }
        // The tail, not the average: a leader starved of CPU commits most entries quickly
        // and stalls the rest for a scheduler period.
        let tail = self.latency.close_round();
        self.close_round(input.now, input.me, input.periods.hold, input.applied_members);
        // Members of earlier epochs are no longer measured or ranked.
        self.rtt.retain(|n, _| input.committed_order.contains(n));
        self.tables.retain(|n, _| input.committed_order.contains(n));
        self.observed.retain(|n, _| input.committed_order.contains(n));
        self.awaiting.retain(|n, _| input.committed_order.contains(n));
        if !input.committed_order.contains(&input.me) {
            return TickOutput::default();
        }
        let mut probes = Vec::new();
        if input.probe_peers {
            let table: Vec<(NodeId, u64)> = input
                .committed_order
                .iter()
                .filter_map(|&m| Some((m, self.fresh_rtt(input.now, m)?)))
                .collect();
            let commit = tail.unwrap_or(0);
            for &to in input.committed_order.iter().filter(|&&m| m != input.me) {
                let sent = self.awaiting.entry(to).or_default();
                if sent.len() as u64 >= FRESH_FOR / PROBE_INTERVAL {
                    sent.remove(0);
                }
                sent.push(input.now.0);
                probes.push((
                    to,
                    Body::RttProbe {
                        incarnation: input.incarnation,
                        sent: input.now.0,
                        commit,
                        table: table.clone(),
                    },
                ));
            }
        }
        let writes: u64 = self.rates.values().sum();
        let costs: Vec<Option<u128>> = if input.may_move && self.policy.moving().is_none() {
            self.rtt_view(input.now, input.me).costs(input.committed_order)
        } else {
            Vec::new()
        };
        let ranked = (!costs.is_empty()).then_some((input.committed_order, &costs[..]));
        let move_order = self
            .policy
            .decide(input.now, input.periods, writes, ranked)
            .map(|first| ranking::reorder_with_first(first, input.committed_order, &costs));
        TickOutput { probes, move_order }
    }

    fn close_round(&mut self, now: Timestamp, me: NodeId, hold: u64, members: &[NodeId]) {
        let writes = core::mem::take(&mut self.writes);
        ranking::fold_rates(&mut self.rates, writes, members);
        let us = ranking::writers_tail(now, me, &self.rates, self.latency.last_tail, &self.observed, members);
        self.policy.sample(now, hold, members, us);
    }

    fn rtt_view(&self, now: Timestamp, me: NodeId) -> RttView<'_> {
        RttView { now, me, rtt: &self.rtt, tables: &self.tables, rates: &self.rates }
    }
}

#[cfg(test)]
impl Placement {
    pub(super) fn moving(&self) -> Option<ProposalId> {
        self.policy.moving()
    }

    pub(super) fn target(&self) -> Option<Target> {
        self.policy.target()
    }

    pub(super) fn tenure(&self) -> Tenure {
        self.policy.tenure()
    }

    pub(super) fn changed_at(&self) -> Option<Timestamp> {
        self.policy.changed_at()
    }

    pub(super) fn exclusion(&self, member: NodeId) -> Option<Exclusion> {
        self.policy.exclusion(member)
    }

    pub(super) fn led(&self, member: NodeId) -> Option<Led> {
        self.policy.led(member)
    }

    pub(super) fn rate(&self, origin: NodeId) -> Option<u64> {
        self.rates.get(&origin).copied()
    }

    pub(super) fn rates_sum(&self) -> u64 {
        self.rates.values().sum()
    }

    pub(super) fn write_counts(&self) -> Vec<(u32, u64)> {
        self.writes.iter().map(|(n, c)| (n.0, *c)).collect()
    }

    pub(super) fn has_state(&self) -> bool {
        !self.rtt.is_empty() || !self.tables.is_empty() || !self.writes.is_empty()
    }

    pub(super) fn tail(&self) -> Option<u64> {
        self.latency.last_tail
    }

    pub(super) fn latency_state(&self) -> (&[u64], u64) {
        (&self.latency.samples, self.latency.stride)
    }

    pub(super) fn awaiting(&self, member: NodeId) -> &[u64] {
        self.awaiting.get(&member).map_or(&[], Vec::as_slice)
    }

    pub(super) fn table(&self, member: NodeId) -> Option<&(Vec<(NodeId, u64)>, Timestamp)> {
        self.tables.get(&member)
    }

    pub(super) fn observed(&self, member: NodeId) -> Option<(u64, Timestamp)> {
        self.observed.get(&member).copied()
    }

    pub(super) fn seed_rtt(&mut self, member: NodeId, rtt_ns: u64, at: Timestamp) {
        self.rtt.insert(member, (rtt_ns, at));
    }

    pub(super) fn seed_table(&mut self, member: NodeId, table: Vec<(NodeId, u64)>, at: Timestamp) {
        self.tables.insert(member, (table, at));
    }

    pub(super) fn seed_observed(&mut self, member: NodeId, commit_ns: u64, at: Timestamp) {
        self.observed.insert(member, (commit_ns, at));
    }

    pub(super) fn seed_writes(&mut self, now: Timestamp, writes: impl IntoIterator<Item = (NodeId, u64)>) {
        self.writes = writes.into_iter().collect();
        self.probing = ProbeSchedule::Active { last_write: now, next_probe: now };
    }

    pub(super) fn seed_awaiting(&mut self, member: NodeId, sents: impl IntoIterator<Item = u64>) {
        self.awaiting.entry(member).or_default().extend(sents);
    }

    pub(super) fn seed_led(&mut self, member: NodeId, led: Led) {
        self.policy.insert_led(member, led);
    }

    pub(super) fn seed_exclusion(&mut self, member: NodeId, exclusion: Exclusion) {
        self.policy.insert_exclusion(member, exclusion);
    }

    pub(super) fn force_close_round(&mut self, now: Timestamp, me: NodeId, hold: u64, members: &[NodeId]) {
        self.close_round(now, me, hold, members);
    }

    pub(super) fn force_active(&mut self, now: Timestamp) {
        self.probing = ProbeSchedule::Active { last_write: now, next_probe: now };
    }
}
