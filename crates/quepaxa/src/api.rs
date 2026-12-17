//! Public configuration, inputs, actions and errors of a [`crate::Replica`].

mod config;
mod error;

use alloc::vec::Vec;
use bytes::Bytes;

pub(crate) use config::ValidatedConfig;
pub use config::{Config, PlacementConfig, RttSource};
pub use error::{ConfigError, Error, MembershipError};

use crate::batch::Entry;
use crate::types::{NodeId, PersistId, ProposalId, Slot, Timestamp};

/// Something that happened outside the replica, fed with [`crate::Replica::handle`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Input {
    /// A network message from a peer, exactly as received.
    Message(Bytes),
    /// Every [`Action::Persist`] with an id up to and including `id` is durable.
    Persisted(PersistId),
    /// Persisting records failed. The replica fences itself: it reports outstanding
    /// proposals as [`Action::Dropped`], ignores further events and refuses requests with
    /// [`Error::Fenced`]. Restart it from its durable records.
    StorageFailed,
}

/// Traffic class of an [`Outbound`] message, for transports that separate streams per peer
/// to avoid head-of-line blocking. Transports that carry all messages on one channel may
/// ignore this.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OutboundClass {
    /// Small liveness and latency probes (`ForwardAck`, `RttProbe`, `RttReply`) that should
    /// never wait behind proposal payloads or bulk data.
    Control,
    /// Ordered consensus messages (`RecordRequest`, `RecordReply`, `Decided`, `Forward`,
    /// `Fetch`, `CatchUp`, `Compacted`, `ReadQuery`, `ReadReply`).
    Consensus,
    /// Bulk payload transfers (`Data` batches and catch-up `Entries`).
    Bulk,
}

impl OutboundClass {
    #[inline]
    pub(crate) fn encode_wire_bits(self) -> u8 {
        (match self {
            Self::Consensus => 0,
            Self::Control => 1,
            Self::Bulk => 2,
        }) << 2
    }

    #[inline]
    pub(crate) fn from_wire_flags(flags: u8) -> Self {
        match (flags >> 2) & 0x03 {
            1 => Self::Control,
            2 => Self::Bulk,
            _ => Self::Consensus,
        }
    }
}

/// Traffic class of an encoded frame, inspected from its Wire v5 header flags.
#[inline]
pub(crate) fn outbound_class(frame: &crate::frame::Frame) -> OutboundClass {
    let head = frame.head();
    if head.len() < 4 || head[0..2] != crate::wire::MAGIC || head[2] != crate::wire::WIRE_VERSION {
        return OutboundClass::Consensus;
    }
    OutboundClass::from_wire_flags(head[3])
}

/// A message to send to one peer.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub struct Outbound {
    /// Destination replica.
    pub to: NodeId,
    /// Encoded message.
    pub frame: crate::frame::Frame,
}

impl Outbound {
    /// Creates an outbound message frame addressed to `to`.
    #[inline]
    #[must_use]
    pub const fn new(to: NodeId, frame: crate::frame::Frame) -> Self {
        Self { to, frame }
    }

    /// Traffic class of this message, for transports that separate streams per peer.
    #[inline]
    #[must_use]
    pub fn class(&self) -> OutboundClass {
        outbound_class(&self.frame)
    }
}

/// Why a local proposal is no longer tracked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub enum DropReason {
    /// The replica fenced itself after a storage failure. As after a crash, the outcome is
    /// unknown: the proposal may already have reached a quorum and may still commit.
    Fenced,
    /// A membership change was decided but ignored by every replica: another change or a
    /// leader rotation came after the configuration it was computed from. Nothing changed;
    /// propose it again against the members now in force.
    Superseded,
    /// A membership change was decided, but this replica learned it from an installed
    /// snapshot, which does not record whether it was applied or ignored. Check the members
    /// now in force.
    Unresolved,
}

/// How [`Action::Persist`] applies its records to durable storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PersistMode {
    /// Append `records` after every previously persisted record.
    Append,
    /// Atomically replace every previously persisted record with `records` (e.g.,
    /// write-new-then-rename), emitted after compaction or snapshot installation.
    Replace,
}

impl PersistMode {
    /// Whether this persist replaces all earlier durable records.
    #[inline]
    #[must_use]
    pub const fn is_replace(self) -> bool {
        matches!(self, Self::Replace)
    }
}

/// Work the caller must carry out, in the order returned.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub enum Action {
    /// Durably persist `records` (appending after earlier `Persist`s or atomically replacing
    /// all earlier records according to `mode`), then send `then`, then report
    /// [`Input::Persisted`]. Never send `then` before `records` are durable.
    Persist {
        /// Completion token to report back.
        id: PersistId,
        /// Opaque records; hand all of them back, in order, to [`crate::Replica::new`] on restart.
        records: Vec<crate::frame::Frame>,
        /// Messages gated on this write.
        then: Vec<Outbound>,
        /// How `records` are applied to durable storage (`Append` vs atomic `Replace`).
        mode: PersistMode,
    },
    /// Send now; no durability required.
    Send(Outbound),
    /// Apply this slot's entries; slots arrive in strict order without gaps, as soon as
    /// they are decided (the local record of the decision may still be in flight). After a
    /// restart, slots already returned are emitted again: recovered from storage, or
    /// learned again from peers.
    Commit {
        /// The slot.
        slot: Slot,
        /// Entries decided in it, possibly none.
        entries: Vec<Entry>,
    },
    /// A local proposal was committed.
    Committed {
        /// The proposal.
        id: ProposalId,
        /// Where it was committed; if an installed snapshot resolved it, that snapshot's
        /// `through` (the proposal is in the log at or before it).
        slot: Slot,
    },
    /// A read is ready: after applying every commit up to and including `slot`, application
    /// state may serve a linearizable read. Emitted after the `Commit` of `slot`.
    ReadReady {
        /// The read ([`crate::Replica::read_barrier`]).
        id: ProposalId,
        /// The last slot the read must reflect.
        slot: Slot,
    },
    /// Slots up to `through` were compacted away at `peer`: fetch that peer's
    /// application snapshot and pass it to [`crate::Replica::install_snapshot`].
    SnapshotNeeded {
        /// A replica that has the snapshot.
        peer: NodeId,
        /// The last slot it covers (at least).
        through: Slot,
    },
    /// A membership change was applied (in the log order of `Commit`): from slot `from`,
    /// `members` (preferred leaders first) are the replicas and majorities are theirs.
    /// A replica not in `members` keeps running until it reports [`Action::Retired`].
    Reconfigured {
        /// The new epoch (the configured members are epoch 0).
        epoch: u64,
        /// First slot of the epoch.
        from: Slot,
        /// The members, preferred leaders first.
        members: Vec<NodeId>,
    },
    /// This replica is not a member of `epoch`, a majority of that epoch's members
    /// durably know every slot before it, and a barrier entry of its own committed with no
    /// later change adding it back: the cluster no longer needs this replica, which may shut
    /// down. Reported once per start. A change decided after that barrier can still add it
    /// back; the operator who proposes one keeps the replica running. See
    /// [`guide::membership`](crate::guide::membership).
    ///
    /// Applies only to single-replica removal from a still-live group via
    /// [`Replica::propose_reconfiguration`](crate::Replica::propose_reconfiguration). When
    /// retiring an entire group during a merge, drain local proposals and wait for
    /// [`Replica::read_barrier`](crate::Replica::read_barrier) instead of proposing an empty
    /// membership.
    Retired {
        /// The epoch this replica is not a member of.
        epoch: u64,
    },
    /// A local proposal will not be reported again (see [`DropReason`] for whether it may
    /// still commit).
    Dropped {
        /// The proposal.
        id: ProposalId,
        /// Why.
        reason: DropReason,
    },
}

/// Counters for observability, from [`crate::Replica::metrics`]. Counters only grow
/// within one incarnation; gauges (marked) go up and down.
/// [`guide::tuning`](crate::guide::tuning) says what unusual values indicate.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub struct Metrics {
    /// Network messages that failed to decode or came from a non-member.
    pub messages_rejected: u64,
    /// Times a step's unanswered record requests were sent again (`retransmit_interval`).
    pub retransmits: u64,
    /// Bulk catch-up requests re-sent after `retransmit_interval`.
    pub catch_up_retries: u64,
    /// Slots this replica learned as decided.
    pub slots_decided: u64,
    /// Decisions this replica's proposers reached on the leader fast path.
    pub fast_path_decisions: u64,
    /// Decided batches whose entries could not be decoded (causing the replica to fence
    /// without emitting an empty commit). Always 0 unless replicas run incompatible versions
    /// or corrupt state is encountered.
    pub corrupt_batches: u64,
    /// Batches of entries forwarded to the leader.
    pub forwarded: u64,
    /// Own entries proposed directly after the leader did not commit them in time.
    pub hedged: u64,
    /// Of those, the ones hedged only because 4 · `hedge_max` had passed since the forward,
    /// although the target kept deciding slots and had acknowledged the forward.
    pub hedges_at_bound: u64,
    /// Forwards sent again because the target had not acknowledged them.
    pub forward_resends: u64,
    /// Bytes of entries those resends carried.
    pub forward_resent_bytes: u64,
    /// Times this replica stepped aside because a write waited too long on its disk.
    pub stepped_aside: u64,
    /// Gauge: decided slots held in memory (bounded by compaction).
    pub retained_slots: u64,
    /// Gauge: recorder registers held in memory.
    pub live_registers: u64,
    /// Times this replica suspected the member it hands entries to of being silent.
    pub suspicions: u64,
    /// Leader-order changes leader placement proposed from this replica.
    pub placement_moves: u64,
    /// Gauge: the membership epoch in force at the applied prefix (0: the configured members).
    pub epoch: u64,
    /// Gauge: this replica's position in the leader order in force at the applied prefix (0:
    /// it leads); the number of members if it is not one.
    pub leader_position: u64,
    /// Data batches this replica sent to members as their origin, one per member
    /// ([`Config::inline_batch_bytes`]).
    pub data_sent: u64,
    /// Data batches this replica asked a holder for: content a record request, a proposal
    /// or a commit needed and this replica did not hold.
    pub fetches: u64,
    /// Fetches asked again of the next holder after `retransmit_interval`.
    pub fetch_retries: u64,
    /// Data batches this replica sent to a member that fetched them.
    pub fetches_served: u64,
    /// Record requests held back until the content they reference arrived.
    pub parked_requests: u64,
    /// Gauge: active in-flight slot limit (`1..=Config::max_in_flight_slots`).
    pub in_flight_slots: u64,
    /// Times the online pipeline tuner changed `in_flight_slots`.
    pub pipeline_adjustments: u64,
}

/// One member of the epoch in force as this replica sees it, from
/// [`crate::Replica::members`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemberView {
    /// The member.
    pub id: NodeId,
    /// Smoothed round trip from this replica, in nanoseconds, if measured recently (only
    /// with [`Config::placement`]).
    pub round_trip: Option<u64>,
    /// The commit index the member's latest message carried (this replica's own for itself).
    pub committed: Option<u64>,
    /// When a message from the member last arrived.
    pub last_heard: Option<Timestamp>,
}
