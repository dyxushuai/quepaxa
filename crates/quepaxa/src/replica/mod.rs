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
mod disk;
mod entries;
mod follow;
mod forwards;
mod gate;
mod init;
mod log;
mod messages;
mod placement;
mod proposing;
mod reads;
mod recovery;
mod retire;
mod snapshot;
mod watch;

use self::gate::Gate;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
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
use crate::dedup::Dedup;
#[cfg(test)]
use crate::durable::Record;
use crate::proposal::{Proposal, ValueKey};
use crate::proposer::SlotProposer;
use crate::recorder::Register;
use crate::rng::ChaCha20;
use crate::schedule::Schedule;
#[cfg(test)]
use crate::types::{MAX_SLOT, ProposalId};
use crate::types::{NodeId, PersistId, Slot, Timestamp};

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

/// Rule P phase of an [`Active`] proposer: waiting for referenced data batches or waiting
/// for recorder answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(super) enum ProposerPhase {
    WaitingContent,
    Requesting { sent_at: Timestamp, resend_at: Timestamp },
}

#[cfg_attr(feature = "model", derive(Clone, Hash))]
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
#[cfg_attr(feature = "model", derive(Clone, Hash))]
enum Effect {
    ReservationDurable(u64),
    DecidedDurable(Slot),
    LocalReply(Body),
}

/// One replica of a QuePaxa cluster: a recorder and a proposer for every slot of the log,
/// with the decided log, leader schedule and durability bookkeeping around them.
///
/// A `Replica` is a state machine without I/O. Each call takes the current time and may
/// queue [`Action`]s; take them with [`Replica::poll_actions`] before the next call and
/// carry them out in order. [`guide::driving`](crate::guide::driving) is the full contract;
/// the [crate docs](crate) have a runnable example.
///
/// `Replica` is `Send + Sync` and is driven from one place at a time.
#[cfg_attr(feature = "model", derive(Clone, Hash))]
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

    // Recorder and decided log.
    registers: BTreeMap<Slot, Register>,
    log: BTreeMap<Slot, Decision>,
    committed: u64,
    /// Contiguous decided prefix whose referenced content is all held and written to the
    /// durable log; used for catch-up and retirement progress (#172).
    held: u64,
    emitted: u64,
    /// Undecided slots someone else drives, with when they last made progress.
    seen: BTreeMap<Slot, Timestamp>,
    /// Slots announced decided whose value this replica does not hold, with the peer last
    /// asked for it and when (`log.rs`).
    unresolved: BTreeMap<Slot, (NodeId, Timestamp)>,
    /// How far peers are ahead, and the bulk request in flight (`recovery.rs`).
    catch_up: recovery::CatchUp,
    /// Periodic `CatchUp` polling while outside the latest epoch (`follow.rs`).
    follow: follow::Follow,
    /// True once this replica has been a voting member of any epoch (configured, recovered,
    /// or learned); a never-a-member observer never retires (`retire.rs`).
    was_member: bool,
    /// Leader schedule as of the decided prefix (`committed`), used to drive slots.
    schedule: Schedule,
    /// The same schedule as of the emitted prefix (`emitted`), carried in `core_state`.
    applied_schedule: Schedule,
    dedup: Dedup,
    /// Batch content custody, rule-R/P parking, staged forwards, and fetch scheduling (`custody.rs`).
    custody: custody::Custody,

    // Proposer side.
    /// Active in-flight slot limit (`1..=cfg.max_in_flight_slots`), movable at runtime
    /// without shrinking the content store or peer-acceptance windows (#251).
    in_flight_slots: u32,
    /// Optional online tuner adjusting `in_flight_slots` while leading (#175).
    tuner: Option<crate::pipeline_tuner::PipelineTuner>,
    proposers: BTreeMap<Slot, Active>,
    /// Own entries awaiting commit and those handed here, queued, forwarded or batched
    /// (`entries.rs`).
    entries: entries::Entries,
    /// Whether this replica suspects the leader it hands entries to (`watch.rs`).
    watch: watch::Watch,
    /// Round trips and write origins for leader placement (`placement.rs`).
    placement: placement::Placement,
    /// Linearizable reads in progress (`reads.rs`).
    reads: reads::Reads,
    /// Smoothed propose-to-commit latency of own proposals that were not hedged, in
    /// nanoseconds.
    commit_latency: Option<u64>,
    /// Smoothed time from starting a slot to its decision at the first step, over slots
    /// whose requests were never sent again, in nanoseconds (`send_requests`).
    request_rtt: Option<u64>,
    /// When `committed` last advanced, used to distinguish normal in-flight pipeline lag on
    /// distant WAN members from a stalled replica needing bulk catch-up.
    last_committed_at: Option<Timestamp>,
    /// When the leader last started a slot, used to pace non-full batches across `W` slots
    /// when online tuning is enabled so adjacent rungs do not convoy together (#175).
    last_slot_started: Option<Timestamp>,
    next_proposal: u64,
    next_alloc: u64,
    /// The slots this incarnation may lead at the top priority (`recovery.rs`).
    reservation: recovery::Reservation,

    // Compaction.
    /// First slot not covered by a snapshot; nothing below it is kept.
    floor: u64,
    /// Core state of the latest snapshot, carried into checkpoints.
    snapshot_state: Option<Bytes>,
    snapshot_asked: Option<Timestamp>,

    retirement: retire::Retirement,
    /// Steps at which this replica's proposers decided, for verification only.
    #[cfg(feature = "model")]
    decided_steps: BTreeMap<Slot, (Proposal, u32)>,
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
            .field("committed", &self.committed)
            .field("held", &self.held)
            .field("emitted", &self.emitted)
            .field("in_flight_slots", &self.in_flight_slots)
            .field("proposers", &self.proposers.len())
            .field("registers", &self.registers.len())
            .field("log", &self.log.len())
            .finish_non_exhaustive()
    }
}

impl Replica {
    /// Not a member of the latest epoch this replica knows: joining, removed, or added back
    /// by a change it has not learned yet.
    fn outside(&self) -> bool {
        !self.schedule.members(Slot(self.schedule.epoch().1)).contains(&self.me)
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
        if let Some(e) = self.gate.after_durable(e) {
            self.apply(e);
        }
    }

    fn flush(&mut self) {
        self.metrics.retained_slots = self.log.len() as u64;
        self.metrics.live_registers = self.registers.len() as u64;
        let applied = Slot(self.emitted);
        let (epoch, from) = self.applied_schedule.epoch();
        self.metrics.epoch = if from <= applied.0 { epoch } else { epoch - 1 };
        self.metrics.leader_position = self.applied_schedule.position(self.me, applied);
        let before = self.gate.issued();
        self.gate.flush(&mut self.actions);
        if self.gate.issued() > before {
            self.watch.disk.issued(before, self.now);
        }
    }

    fn on_persisted(&mut self, id: PersistId) -> Result<(), Error> {
        let effects = self.gate.persisted(id, &mut self.actions)?;
        let d = self.hedge_delay();
        self.watch.disk.completed(id.0, self.now, d);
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
                self.registers.remove(&slot);
            }
            Effect::LocalReply(body) => self.inbox.push_back((self.me, body)),
        }
    }

    pub(super) fn restart_placement_hold(&mut self) {
        let leader = self.applied_schedule.leader(Slot(self.emitted));
        let changed = self.applied_schedule.generation() > 0;
        self.placement.on_restart(self.now, leader, changed);
    }

    fn fence(&mut self) {
        self.phase.fence();
        let moving = self.placement.fence();
        let internal = [self.retirement.fence(), moving];
        self.watch.fwd.clear();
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

#[cfg(feature = "model")]
impl Replica {
    /// Protocol-internal state for invariant checking in tests only.
    #[doc(hidden)]
    #[must_use]
    pub fn inspect(&self) -> crate::inspect::Inspection {
        crate::inspect::Inspection {
            registers: self.registers.iter().map(|(s, r)| (s.0, r.into())).collect(),
            decided_here: self.decided_steps.iter().map(|(s, (p, step))| (s.0, p.into(), *step)).collect(),
            decided: self.log.iter().map(|(s, d)| (s.0, d.view())).collect(),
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

    /// Single slot's register view for incremental G3 verification.
    #[doc(hidden)]
    #[must_use]
    pub fn register_view(&self, slot: u64) -> Option<crate::inspect::RegisterView> {
        self.registers.get(&Slot(slot)).map(Into::into)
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
mod disk_tests;
#[cfg(test)]
mod egress_tests;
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
