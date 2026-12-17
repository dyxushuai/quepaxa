//! Recovery: a replica's way from a start to normal operation and catching up with peers.
//!
//! Two pieces of state, kept apart because each combination of them is reachable (#200):
//!
//! - [`Phase`]: `Recovering → Live`, and any phase `→ Fenced`. A replica restarted from
//!   durable records with someone to ask starts `Recovering`: it asks every known replica
//!   where the log is, on the retransmit timer, until a majority of the members at its decided
//!   prefix (counting itself) has answered. Others start `Live`. A storage failure fences it
//!   for good: it then ignores every input.
//! - [`CatchUp`]: the most advanced commit index a peer advertised, and the bulk request in
//!   flight. A replica falls behind and catches up in any phase, and a request is still
//!   outstanding when an unanswered peer's slots arrive another way, so catching up is not a
//!   phase: it is read from the commit indexes (and, outside the membership, from the read
//!   mark) every time.
//!
//! Top-priority slot reservations live in [`super::reservation::Reservation`] (FR1–FR4
//! timing-free). Proved on a port in `verification/verus/recovery.rs`.

use alloc::collections::BTreeSet;

use super::Replica;
use crate::codec::Body;
use crate::types::{NodeId, Slot, Timestamp};

/// Where this replica is between its start and its end.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) enum Phase {
    /// Restarted: asking every known replica where the log is (again at `probe_at`) until a
    /// majority of the members has answered, not just one: one as far behind as this
    /// replica tells it nothing.
    Recovering { probe_at: Timestamp, answered: BTreeSet<NodeId> },
    /// Started fresh, alone, or answered by a majority.
    Live,
    /// A storage failure: nothing happens any more.
    Fenced,
}

impl Phase {
    /// `Recovering` after a restart (until `probed` says when to ask again, or that there is
    /// nobody to ask), `Live` otherwise.
    pub(super) fn start(restarted: bool, now: Timestamp) -> Self {
        if restarted { Self::Recovering { probe_at: now, answered: BTreeSet::new() } } else { Self::Live }
    }

    pub(super) fn fenced(&self) -> bool {
        *self == Self::Fenced
    }

    pub(super) fn recovering(&self) -> bool {
        self.probe_at().is_some()
    }

    /// When to ask the replicas that have not answered again, while recovering.
    pub(super) fn probe_at(&self) -> Option<Timestamp> {
        match self {
            Self::Recovering { probe_at, .. } => Some(*probe_at),
            Self::Live | Self::Fenced => None,
        }
    }

    /// The replicas were asked while recovering: again at `at`, or never with nobody to ask.
    /// Answers already in count.
    pub(super) fn probed(&mut self, at: Option<Timestamp>) {
        let Self::Recovering { probe_at, .. } = self else { return };
        match at {
            Some(at) => *probe_at = at,
            None => *self = Self::Live,
        }
    }

    /// `from` answered with a catch-up page (empty or not).
    pub(super) fn answered(&mut self, from: NodeId) {
        if let Self::Recovering { answered, .. } = self {
            answered.insert(from);
        }
    }

    /// Recovered once a majority of `members`, counting `me`, answered.
    pub(super) fn check(&mut self, me: NodeId, members: &[NodeId]) {
        let Self::Recovering { answered, .. } = self else { return };
        let count = members.iter().filter(|m| **m == me || answered.contains(m)).count();
        if count > members.len() / 2 {
            *self = Self::Live;
        }
    }

    pub(super) fn fence(&mut self) {
        *self = Self::Fenced;
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
enum PeerProgress {
    #[default]
    None,
    Ahead {
        index: u64,
        peer: NodeId,
    },
}

impl PeerProgress {
    fn index(self) -> u64 {
        match self {
            Self::None => 0,
            Self::Ahead { index, .. } => index,
        }
    }

    fn peer(self) -> Option<NodeId> {
        match self {
            Self::None => None,
            Self::Ahead { peer, .. } => Some(peer),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
enum CatchUpState {
    #[default]
    Idle,
    Deferred {
        since: Timestamp,
    },
    InFlight {
        peer: NodeId,
        sent_at: Timestamp,
    },
}

/// How far peers are ahead, and the bulk catch-up request in flight.
#[derive(Clone, Debug, Default)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) struct CatchUp {
    /// The largest commit index a replica of a known epoch advertised, and who did.
    progress: PeerProgress,
    state: CatchUpState,
}

impl CatchUp {
    /// `from` advertised `commit_index` in an envelope.
    pub(super) fn heard(&mut self, from: NodeId, commit_index: u64) {
        if commit_index > self.progress.index() {
            self.progress = PeerProgress::Ahead { index: commit_index, peer: from };
        }
    }

    /// The largest commit index a replica of a known epoch advertised.
    pub(super) fn ahead(&self) -> u64 {
        self.progress.index()
    }

    /// A peer decided slots past `committed`.
    pub(super) fn ahead_of(&self, committed: u64) -> bool {
        self.ahead() > committed
    }

    /// Worth a bulk catch-up request: for a member, more than the next slot is decided
    /// elsewhere (the next one alone comes with the traffic); for a replica outside the
    /// membership, nobody broadcasts `Decided` to it, so even one slot ahead is behind.
    pub(super) fn behind(&self, committed: u64, outside: bool) -> bool {
        if outside { self.ahead() > committed } else { self.ahead() > committed + 1 }
    }

    fn in_flight_req(&self) -> Option<(NodeId, Timestamp)> {
        match self.state {
            CatchUpState::InFlight { peer, sent_at } => Some((peer, sent_at)),
            CatchUpState::Idle | CatchUpState::Deferred { .. } => None,
        }
    }

    /// Whether a request may be (re)sent now.
    pub(super) fn due(&self, now: Timestamp, interval: u64) -> bool {
        self.in_flight_req().is_none_or(|(_, t)| t.after(interval) <= now)
    }

    /// Whether a bulk catch-up request is currently in flight.
    pub(super) fn in_flight(&self) -> bool {
        matches!(self.state, CatchUpState::InFlight { .. })
    }

    /// Peer whose in-flight bulk catch-up request has timed out at `now`, if any.
    pub(super) fn timed_out_peer(&self, now: Timestamp, interval: u64) -> Option<NodeId> {
        self.in_flight_req().filter(|(_, t)| t.after(interval) <= now).map(|(p, _)| p)
    }

    pub(super) fn requested(&mut self, peer: NodeId, now: Timestamp) {
        self.state = CatchUpState::InFlight { peer, sent_at: now };
    }

    /// Defers timer-driven catch-up by `retransmit_interval` from the first deferred notice
    /// (e.g. `Body::Data` on the bulk stream) while no request is in flight.
    pub(super) fn defer(&mut self, now: Timestamp) {
        if matches!(self.state, CatchUpState::Idle) {
            self.state = CatchUpState::Deferred { since: now };
        }
    }

    /// Clears any deferred catch-up timer once `committed` catches up with `ahead`.
    pub(super) fn advanced(&mut self, committed: u64, outside: bool) {
        if !self.behind(committed, outside) && matches!(self.state, CatchUpState::Deferred { .. }) {
            self.state = CatchUpState::Idle;
        }
    }

    /// Worth a bulk catch-up request when allowing `lag` in-flight slots to arrive via normal
    /// `RecordRequest` / `Decided` traffic.
    pub(super) fn behind_by(&self, committed: u64, lag: u64) -> bool {
        self.ahead() > committed.saturating_add(lag)
    }

    /// A page from `from` was applied, bringing the prefix to `committed`. Only the answer
    /// to the request in flight moves it along: a page ends it, and returns whom to ask for
    /// the next one if still behind; an empty one leaves it to the timer.
    pub(super) fn page(
        &mut self,
        from: NodeId,
        empty: bool,
        committed: u64,
        outside: bool,
        now: Timestamp,
    ) -> Option<NodeId> {
        if !matches!(self.state, CatchUpState::InFlight { peer, .. } if peer == from) {
            return None;
        }
        if empty {
            self.state = CatchUpState::InFlight { peer: from, sent_at: now };
            return None;
        }
        self.state = CatchUpState::Idle;
        self.behind(committed, outside).then_some(from)
    }

    /// When to retry a bulk request on the timer, while behind a peer. Outside membership,
    /// fires immediately unless a request is already in flight. For a voting member, respects
    /// both any in-flight request interval and any deferred bulk-stream grace (`defer_since`),
    /// and within the active pipeline `window` also waits until `interval` after
    /// `last_committed`.
    pub(super) fn deadline_with(
        &self,
        committed: u64,
        outside: bool,
        window: u64,
        last_committed: Option<Timestamp>,
        now: Timestamp,
        interval: u64,
    ) -> Option<Timestamp> {
        let behind =
            self.behind(committed, outside) || (last_committed.is_some() && self.ahead_of(committed));
        if !behind || (self.progress.peer().is_none() && !self.in_flight()) {
            return None;
        }
        if outside {
            return Some(self.in_flight_req().map_or(now, |(_, t)| t.after(interval)));
        }
        let timer = match self.state {
            CatchUpState::InFlight { sent_at, .. } | CatchUpState::Deferred { since: sent_at } => {
                sent_at.after(interval)
            }
            CatchUpState::Idle => now,
        };
        if self.behind_by(committed, window) {
            Some(timer)
        } else {
            let quiet_at = last_committed.map_or(timer, |t| t.after(interval));
            Some(timer.max(quiet_at))
        }
    }

    /// Whom to ask on the timer: delegates to `deadline_with` so timer scheduling and firing
    /// never disagree; when not behind any peer, falls back to `read_from` once due.
    #[expect(
        clippy::too_many_arguments,
        reason = "forwards Replica catch-up context alongside fallback selector"
    )]
    pub(super) fn retry_with(
        &self,
        committed: u64,
        outside: bool,
        window: u64,
        last_committed: Option<Timestamp>,
        now: Timestamp,
        interval: u64,
        read_from: impl FnOnce() -> Option<NodeId>,
    ) -> Option<NodeId> {
        if let Some(due) = self.deadline_with(committed, outside, window, last_committed, now, interval) {
            return (due <= now)
                .then(|| self.progress.peer().or_else(|| self.in_flight_req().map(|(p, _)| p)))
                .flatten();
        }
        self.due(now, interval).then(read_from).flatten()
    }

    /// A snapshot answered any request in flight; whom to ask for what was decided after it.
    pub(super) fn installed(&mut self, committed: u64) -> Option<NodeId> {
        self.state = CatchUpState::Idle;
        self.progress.peer().filter(|_| self.ahead_of(committed))
    }
}

impl Replica {
    /// Asks every known replica where the log is (again on the retransmit timer, until a
    /// majority of the members answered; see `check_probe_answers`).
    pub(super) fn probe_peers(&mut self) {
        self.check_probe_answers();
        if !self.phase.recovering() {
            return;
        }
        let peers: BTreeSet<NodeId> = self
            .cfg
            .as_config()
            .members
            .iter()
            .copied()
            .chain(self.log_state.schedule().everyone().iter().copied())
            .filter(|&m| m != self.me)
            .collect();
        // Nobody to ask (a single member): nothing to wait for either.
        self.phase.probed((!peers.is_empty()).then(|| self.now.after(self.cfg.retransmit_interval_ns())));
        let committed = Slot(self.log_state.committed());
        for peer in peers {
            self.send(peer, Body::CatchUp { from: committed });
        }
    }

    /// Ends the startup probe once a majority of the members at the decided prefix, counting
    /// this replica, answered it. Checked after a page is applied: a page that crosses into a
    /// new epoch must be answered by its members, not the old ones.
    pub(super) fn check_probe_answers(&mut self) {
        let members = self.log_state.committed_members();
        self.phase.check(self.me, members);
    }

    /// Active pipeline margin tolerated on a committing voting member before requesting bulk
    /// `CatchUp`: twice `max_in_flight_slots` covers in-flight pipelining plus one-way WAN
    /// `Decided` propagation skew without delaying recovery once commits stall.
    pub(super) fn catch_up_window(&self) -> u64 {
        self.window().saturating_mul(2)
    }

    /// How many slots of peer `commit_index` lead are tolerated as normal in-flight pipelining
    /// before triggering bulk `CatchUp` (`Body::Entries`): `0` outside membership,
    /// `catch_up_window()` while `committed` advanced within `retransmit_interval`, and `1`
    /// once quiet/stalled.
    pub(super) fn catch_up_lag(&self) -> u64 {
        if self.outside() {
            return 0;
        }
        if self
            .pacing
            .last_committed_at()
            .is_some_and(|t| self.now < t.after(self.cfg.retransmit_interval_ns()))
        {
            self.catch_up_window()
        } else {
            1
        }
    }

    /// Whether a bulk catch-up request may be (re)sent now.
    pub(super) fn catch_up_due(&self) -> bool {
        self.catch_up.due(self.now, self.cfg.retransmit_interval_ns())
    }

    /// Known peers for catch-up: `preferred` (if any), current members, any known schedule
    /// members, and initial configured members, excluding `self.me`.
    fn catch_up_ring(&self, preferred: Option<NodeId>) -> alloc::vec::Vec<NodeId> {
        let mut ring = alloc::vec::Vec::new();
        let mut push = |n: NodeId| {
            if n != self.me && !ring.contains(&n) {
                ring.push(n);
            }
        };
        if let Some(p) = preferred {
            push(p);
        }
        for &m in self.log_state.committed_members() {
            push(m);
        }
        for &m in self.log_state.schedule().everyone() {
            push(m);
        }
        for &m in &self.cfg.as_config().members {
            push(m);
        }
        ring
    }

    /// Fallback peer when an outside reader's round stalls without any higher mark answer.
    pub(super) fn fallback_catch_up_peer(&self) -> Option<NodeId> {
        self.catch_up_ring(None).into_iter().next()
    }

    /// Rotates bulk catch-up away from `timed_out` across current and known peers so a
    /// retired or crashed target never strands catch-up forever.
    pub(super) fn next_catch_up_peer(&self, preferred: NodeId, timed_out: Option<NodeId>) -> NodeId {
        let Some(failed) = timed_out else {
            return preferred;
        };
        let ring = self.catch_up_ring(Some(preferred));
        if ring.is_empty() {
            return preferred;
        }
        ring.iter().position(|&m| m == failed).map_or(ring[0], |pos| ring[(pos + 1) % ring.len()])
    }

    /// Fetches the decided prefix from `committed` in bulk.
    pub(super) fn request_catch_up(&mut self, peer: NodeId) {
        self.catch_up.requested(peer, self.now);
        self.send(peer, Body::CatchUp { from: Slot(self.log_state.committed()) });
    }
}

#[cfg(test)]
mod tests;
