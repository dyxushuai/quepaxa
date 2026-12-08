//! The sans-IO replica: one proposer and one recorder per slot, a decided log, and the
//! durability gate that keeps replies behind the writes they depend on (ADR 0002).
//!
//! `gate` holds the durability gate, `log` the recorder and decided-log side, `messages`
//! sending and receiving, `recovery` the way from a start to normal operation (the phase,
//! catching up, the leader's reservation), `proposing` the proposer side (batching,
//! forwarding to the leader, hedging, stalled slots), `entries` where entries wait until
//! they commit.

mod api;
mod custody;
mod entries;
mod follow;
mod gate;
mod init;
mod log;
mod log_state;
mod messages;
mod placement;
mod proposing;
mod reads;
mod recovery;
mod reservation;
mod retire;
mod rules;
mod snapshot;
mod watch;

use self::gate::Gate;
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
#[cfg(test)]
use bytes::Bytes;

use crate::api::{Action, Config, DropReason, Error, Metrics};
#[cfg(test)]
use crate::api::{Input, MemberView, Outbound};
#[cfg(test)]
use crate::batch::{self, Entry, Item, Kind, Piece};
use crate::codec::{Body, WireCtx};
#[cfg(test)]
use crate::codec::{Envelope, Message};
#[cfg(test)]
use crate::core_state::CoreState;
#[cfg(test)]
use crate::dedup::Dedup;
#[cfg(test)]
use crate::durable::Record;
#[cfg(test)]
use crate::proposal::Proposal;
use crate::proposal::ValueKey;
use crate::proposer::SlotProposer;
#[cfg(test)]
use crate::recorder::Register;
use crate::rng::ChaCha20;
#[cfg(test)]
use crate::schedule::Schedule;
#[cfg(test)]
use crate::types::{MAX_SLOT, ProposalId};
use crate::types::{NodeId, PersistId, Slot, Timestamp};

/// Rule P phase of an [`Active`] proposer: waiting for referenced data batches or waiting
/// for recorder answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) enum ProposerPhase {
    WaitingContent,
    Requesting { sent_at: Timestamp, resend_at: Timestamp },
}

#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
struct Active {
    prop: SlotProposer,
    batch: u64,
    phase: ProposerPhase,
    /// When this replica started proposing in the slot.
    started: Timestamp,
    /// Recorder that reported the currently adopted working value, if any.
    holder: Option<NodeId>,
    /// Recorders that reported candidate values in the current step's replies.
    holders: BTreeMap<ValueKey, NodeId>,
}

impl Active {
    #[cfg(test)]
    pub(super) fn is_waiting_content(&self) -> bool {
        matches!(self.phase, ProposerPhase::WaitingContent)
    }

    pub(super) fn resend_at(&self) -> Option<Timestamp> {
        match self.phase {
            ProposerPhase::WaitingContent => None,
            ProposerPhase::Requesting { resend_at, .. } => Some(resend_at),
        }
    }

    pub(super) fn sent_at(&self) -> Option<Timestamp> {
        match self.phase {
            ProposerPhase::WaitingContent => None,
            ProposerPhase::Requesting { sent_at, .. } => Some(sent_at),
        }
    }
}

/// Work deferred until the next `Persist` is acknowledged.
#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
enum Effect {
    ReservationDurable(u64),
    DecidedDurable(Slot),
    LocalReply(Body),
}

#[derive(Default)]
#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
struct PeerIncarnations(BTreeMap<NodeId, u64>);

/// One replica of a QuePaxa cluster: a recorder and a proposer for every slot of the log,
/// with the decided log, leader schedule and durability bookkeeping around them.
///
/// A `Replica` is a state machine without I/O. Each call takes the current time and may
/// queue [`Action`]s; take them with [`Replica::poll_actions`] before the next call and
/// carry them out in order. [`guide::driving`](crate::guide::driving) is the full contract;
/// the [crate docs](crate) have a runnable example.
///
/// `Replica` is `Send + Sync` and is driven from one place at a time.
#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
pub struct Replica {
    cfg: Config,
    me: NodeId,
    wire: WireCtx,
    rng: ChaCha20,
    incarnation: u64,
    now: Timestamp,
    /// `Recovering → Live`, or `Fenced` (`recovery.rs`).
    phase: recovery::Phase,
    metrics: Metrics,

    gate: Gate<Effect>,
    actions: Vec<Action>,
    inbox: VecDeque<(NodeId, Body)>,

    // Recorder, decided log, schedules, dedup, and watermarks (`log_state.rs`).
    log_state: log_state::LogState,
    /// Undecided slots someone else drives, with when they last made progress.
    seen: BTreeMap<Slot, Timestamp>,
    /// Slots announced decided whose value this replica does not hold, with the peer last
    /// asked for it and when (`log.rs`).
    unresolved: BTreeMap<Slot, (NodeId, Timestamp)>,
    /// How far peers are ahead, and the bulk request in flight (`recovery.rs`).
    catch_up: recovery::CatchUp,
    /// Periodic `CatchUp` polling while outside the latest epoch (`follow.rs`).
    follow: follow::Follow,
    /// Batch content custody, rule-R/P parking, staged forwards, and fetch scheduling (`custody.rs`).
    custody: custody::Custody,

    // Proposer side.
    /// Active in-flight slot limit (`1..=cfg.max_in_flight_slots`), movable at runtime
    /// without shrinking the content store or peer-acceptance windows (#251).
    in_flight_slots: u32,
    /// Optional online tuner adjusting `in_flight_slots` while leading (#175).
    tuner: Option<Box<crate::pipeline_tuner::PipelineTuner>>,
    proposers: BTreeMap<Slot, Active>,
    /// Own entries awaiting commit and those handed here, queued, forwarded or batched
    /// (`entries.rs`).
    entries: entries::Entries,
    /// Whether this replica suspects the leader it hands entries to (`watch.rs`).
    watch: watch::Watch,
    /// Round trips and write origins for leader placement (`placement.rs`).
    placement: Option<Box<placement::Placement>>,
    /// Linearizable reads in progress (`reads.rs`).
    reads: reads::Reads,
    /// Smoothed propose-to-commit latency of own proposals that were not hedged, in
    /// nanoseconds.
    commit_latency: Option<u64>,
    /// Smoothed time from starting a slot to its decision at the first step, over slots
    /// whose requests were never sent again, in nanoseconds (`send_requests`).
    request_rtt: Option<u64>,
    /// Whether `request_rtt` was seeded externally by `note_peer_rtt` rather than observed
    /// from a real slot reply.
    request_rtt_seeded: bool,
    /// When `committed` last advanced, used to distinguish normal in-flight pipeline lag on
    /// distant WAN members from a stalled replica needing bulk catch-up.
    last_committed_at: Option<Timestamp>,
    /// When the leader last started a slot, used to pace non-full batches across `W` slots
    /// when online tuning is enabled so adjacent rungs do not convoy together (#175).
    last_slot_started: Option<Timestamp>,
    next_proposal: u64,
    next_alloc: u64,
    /// The slots this incarnation may lead at the top priority (`reservation.rs`).
    reservation: reservation::Reservation,

    /// Highest authenticated wire incarnation observed per known peer, seeded from `Dedup`.
    peer_incarnations: Option<Box<PeerIncarnations>>,

    // Compaction cooldown and retirement.
    snapshot_asked: Option<Timestamp>,

    retirement: retire::Retirement,
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Replica>();
};

impl core::fmt::Debug for Replica {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Replica")
            .field("id", &self.me)
            .field("incarnation", &self.incarnation)
            .field("phase", &self.phase)
            .field("committed", &self.log_state.committed())
            .field("held", &self.log_state.held())
            .field("emitted", &self.log_state.emitted())
            .field("in_flight_slots", &self.in_flight_slots)
            .field("proposers", &self.proposers.len())
            .field("registers", &self.log_state.register_count())
            .field("log", &self.log_state.log_count())
            .finish_non_exhaustive()
    }
}

impl Replica {
    /// Not a member of the latest epoch this replica knows: joining, removed, or added back
    /// by a change it has not learned yet.
    fn outside(&self) -> bool {
        self.log_state.outside(self.me)
    }

    /// Configured maximum window (`cfg.max_in_flight_slots`): bounds peer acceptance,
    /// reservation horizons and catch-up.
    fn window(&self) -> u64 {
        u64::from(self.cfg.max_in_flight_slots)
    }

    /// Active driving window (`in_flight_slots`): how many slots this replica drives at once.
    fn active_window(&self) -> u64 {
        u64::from(self.in_flight_slots)
    }

    pub(super) fn apply_tuned_w(&mut self, w: u32) {
        if w != self.in_flight_slots {
            self.in_flight_slots = w;
            self.metrics.in_flight_slots = u64::from(w);
            self.metrics.pipeline_adjustments += 1;
        }
    }

    // ---- durability gate ----

    /// Runs `e` now if nothing is waiting on storage, else once it is durable.
    fn after_durable(&mut self, e: Effect) {
        if self.phase.fenced() {
            return;
        }
        if let Some(e) = self.gate.after_durable(e) {
            self.apply(e);
        }
    }

    fn flush(&mut self) {
        self.metrics.retained_slots = self.log_state.log_count() as u64;
        self.metrics.live_registers = self.log_state.register_count() as u64;
        let (epoch, leader_position) = self.log_state.applied_epoch_and_position(self.me);
        self.metrics.epoch = epoch;
        self.metrics.leader_position = leader_position;
        let before = self.gate.issued();
        self.gate.flush(&mut self.actions);
        if self.gate.issued() > before {
            self.watch.disk_issued(before, self.now);
        }
        coalesce_send_runs(&mut self.actions, self.cfg.max_message_bytes as usize);
    }

    fn on_persisted(&mut self, id: PersistId) -> Result<(), Error> {
        let effects = self.gate.persisted(id, &mut self.actions)?;
        let d = self.hedge_delay();
        self.watch.disk_completed(id.0, self.now, d);
        for e in effects {
            self.apply(e);
        }
        Ok(())
    }

    fn apply(&mut self, e: Effect) {
        match e {
            Effect::ReservationDurable(t) => self.reservation.made_durable(t),
            // The recorder state is only garbage once the decision is durable here.
            Effect::DecidedDurable(slot) => {
                self.log_state.retire_register(slot);
            }
            Effect::LocalReply(body) => self.inbox.push_back((self.me, body)),
        }
    }

    pub(super) fn restart_placement_hold(&mut self) {
        if let Some(p) = &mut self.placement {
            let (leader, changed) = self.log_state.applied_leader_and_changed();
            p.on_restart(self.now, leader, changed);
        }
    }

    fn fence(&mut self) {
        self.phase.fence();
        let moving = self.placement.as_mut().and_then(|p| p.fence());
        let internal = [self.retirement.fence(), moving];
        self.watch.fence();
        for id in self.entries.fence().into_iter().map(|l| l.id).filter(|id| !internal.contains(&Some(*id))) {
            self.actions.push(Action::Dropped { id, reason: DropReason::Fenced });
        }
        self.drop_reads();
        self.follow.stop();
        self.proposers.clear();
        self.unresolved.clear();
        self.custody.fence();
        self.inbox.clear();
        self.gate.fence();
    }
}

#[inline]
fn any_run_can_coalesce(actions: &[Action]) -> bool {
    if actions.len() <= 1 {
        return false;
    }
    let mut start = 0;
    while start < actions.len() {
        while start < actions.len() && !matches!(actions[start], Action::Send(_)) {
            start += 1;
        }
        let mut end = start;
        while end < actions.len() && matches!(actions[end], Action::Send(_)) {
            end += 1;
        }
        for i in start..end {
            let Action::Send(oi) = &actions[i] else { continue };
            if !oi.frame.tail().is_empty() {
                continue;
            }
            for action_j in &actions[i + 1..end] {
                let Action::Send(oj) = action_j else { continue };
                if oj.to != oi.to {
                    continue;
                }
                if oi.class() != oj.class() || !oj.frame.tail().is_empty() {
                    break;
                }
                return true;
            }
        }
        start = end;
    }
    false
}

#[inline]
fn coalesce_send_runs(actions: &mut Vec<Action>, max_packet_bytes: usize) {
    if any_run_can_coalesce(actions) {
        coalesce_send_runs_slow(actions, max_packet_bytes);
    }
}

#[cold]
#[inline(never)]
fn coalesce_send_runs_slow(actions: &mut Vec<Action>, max_packet_bytes: usize) {
    let mut out = Vec::with_capacity(actions.len());
    let mut run = Vec::new();
    for action in actions.drain(..) {
        match action {
            Action::Send(item) => run.push(item),
            other => {
                if !run.is_empty() {
                    out.extend(
                        crate::codec::coalesce_outbound(core::mem::take(&mut run), max_packet_bytes)
                            .into_iter()
                            .map(Action::Send),
                    );
                }
                out.push(other);
            }
        }
    }
    if !run.is_empty() {
        out.extend(crate::codec::coalesce_outbound(run, max_packet_bytes).into_iter().map(Action::Send));
    }
    *actions = out;
}

#[cfg(quepaxa_model)]
impl Replica {
    /// Protocol-internal state for invariant checking in tests only.
    #[doc(hidden)]
    #[must_use]
    pub fn inspect(&self) -> crate::inspect::Inspection {
        crate::inspect::Inspection {
            registers: self.log_state.register_views(),
            decided_here: self.log_state.decided_here_views(),
            decided: self.log_state.decided_views(),
            local_batches: self.entries.batch_count(),
            entries: self.entry_probes(),
        }
    }

    /// Visits protocol-internal state without heap allocations for invariant checking in tests.
    #[doc(hidden)]
    pub fn observe_state<E>(
        &self,
        visit: impl FnMut(crate::inspect::Observation) -> Result<(), E>,
    ) -> Result<(), E> {
        self.observe_state_from(0, visit)
    }

    /// Visits protocol-internal state starting from `min_slot` for `log` and `decided_steps`,
    /// avoiding O(S^2) re-scans of already-verified decided prefixes.
    #[doc(hidden)]
    pub fn observe_state_from<E>(
        &self,
        min_slot: u64,
        visit: impl FnMut(crate::inspect::Observation) -> Result<(), E>,
    ) -> Result<(), E> {
        self.log_state.observe_from(min_slot, visit)
    }

    /// Single slot's register view for incremental G3 verification.
    #[doc(hidden)]
    #[must_use]
    pub fn register_view(&self, slot: u64) -> Option<crate::inspect::RegisterView> {
        self.log_state.register_view(slot)
    }

    /// Hash of the complete replica state, for state-space exploration in tests only.
    #[doc(hidden)]
    #[must_use]
    pub fn fingerprint(&self) -> u64 {
        let mut h = crate::inspect::FastHasher::default();
        core::hash::Hash::hash(self, &mut h);
        core::hash::Hasher::finish(&h)
    }
}

#[cfg(test)]
mod bug_props;
#[cfg(test)]
mod content_tests;
#[cfg(test)]
mod decided_tests;
#[cfg(test)]
mod egress_tests;
#[cfg(test)]
mod messages_tests;
#[cfg(test)]
mod mutant_kill_tests;
#[cfg(test)]
mod observer_tests;
#[cfg(test)]
mod placement_tests;
#[cfg(test)]
mod proposing_tests;
#[cfg(test)]
mod ranking_tests;
#[cfg(test)]
mod rotation_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tla_traces;
#[cfg(test)]
mod watch_tests;
