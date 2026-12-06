//! Public configuration, inputs, actions and errors of a [`crate::Replica`].

use alloc::vec::Vec;
use bytes::Bytes;
use core::fmt;

use crate::batch::Entry;
use crate::types::{NodeId, PersistId, ProposalId, Slot, Timestamp};

const MILLI: u64 = 1_000_000;

/// Envelope and proposal framing budget on top of the values a message carries.
const MESSAGE_OVERHEAD: u64 = 1024;

/// Configuration of one replica, checked by [`crate::Replica::new`].
///
/// Every member must use the same `cluster_id`, `members` (the initial membership),
/// `leader_order` and `max_batch_bytes`; `seed` must be fresh CSPRNG output on every start,
/// including restarts. [`Config::new`] fills the limits and timers with defaults for a LAN;
/// [`guide::tuning`](crate::guide::tuning) explains each field and when to change it.
///
/// # Examples
///
/// ```
/// use quepaxa::{Config, NodeId};
///
/// const MILLI: u64 = 1_000_000;
/// let members = vec![NodeId(0), NodeId(1), NodeId(2)];
/// let mut cfg = Config::new(*b"orders-cluster-1", NodeId(1), members, [3; 32]);
/// // A cluster spread over regions with ~150 ms round trips:
/// cfg.retransmit_interval = 400 * MILLI;
/// cfg.hedge_max = 3_000 * MILLI;
/// cfg.leader_order = vec![NodeId(1), NodeId(0), NodeId(2)];
/// ```
#[derive(Clone)]
#[cfg_attr(feature = "model", derive(Hash))]
#[non_exhaustive]
pub struct Config {
    /// Identifies the cluster; messages from other clusters are dropped.
    pub cluster_id: [u8; 16],
    /// This replica.
    pub id: NodeId,
    /// All replicas, including this one.
    pub members: Vec<NodeId>,
    /// Randomness for proposal priorities. Liveness relies on the network being unable to
    /// predict it, so never reuse a seed across starts.
    pub seed: [u8; 32],
    /// Upper bound on the encoded entries of one batch (one slot), at least 64. Cluster-wide:
    /// every member must use the same value.
    pub max_batch_bytes: u32,
    /// Upper bound on one encoded network message; larger inputs are dropped unread. Must be
    /// at least `2 * max_batch_bytes + 1024` (a reply can carry two full values).
    pub max_message_bytes: u32,
    /// Maximum number of slots this replica may drive concurrently (at most 64). Active
    /// concurrency starts here and may be lowered or raised within `1..=max_in_flight_slots`
    /// at runtime via [`crate::Replica::set_in_flight_slots`].
    pub max_in_flight_slots: u32,
    /// How many local proposals may be pending before [`Error::Busy`].
    pub max_outstanding_proposals: u32,
    /// The shortest wait before an unanswered record request is sent again, in
    /// nanoseconds: a floor, not a period. The first resend waits this or twice the
    /// smoothed round trip of first-step slots never resent, whichever is longer; each
    /// further resend of the same step waits twice as long as the one before, up to
    /// `hedge_max` (or the floor, if that is longer). The default (50 ms) suits a LAN; across regions set it above the round
    /// trip to the farthest member of a majority, or the first requests are sent twice
    /// before a round trip has been measured. Catch-up, read and probe retries still
    /// repeat at this interval.
    pub retransmit_interval: u64,
    /// Lower bound of the adaptive hedge delay, in nanoseconds.
    pub hedge_min: u64,
    /// Upper bound of the adaptive hedge delay, in nanoseconds; a quarter of it is used
    /// until a commit latency has been observed. Keep it above the slowest client commit
    /// path (through the leader) or followers hedge routinely, which costs throughput.
    pub hedge_max: u64,
    /// Preferred leaders, first to last: every member once. Empty (the default) means by
    /// id. Put the member with the fastest path to a majority first: on a WAN the
    /// placement alone can change client latency about 2x. The leader moves down this
    /// order only when it stops getting its values decided.
    ///
    /// Members with different orders would disagree on who leads, so the order is folded
    /// into the cluster identity on the wire: such members ignore each other. It is fixed
    /// for the life of the cluster's state: a replica refuses to start from, or install, a
    /// snapshot built under another order.
    pub leader_order: Vec<NodeId>,
    /// Whether this member takes part in leader placement: while writes flow it probes
    /// every member once a second for round trips and counts where writes come from, and
    /// while it leads it moves the leader to the member that gives writers the lowest
    /// commit latency, by an ordinary leader-order change. Members with it off neither
    /// probe nor answer, so enable it on every member. Off by default. See
    /// [`guide::tuning`](crate::guide::tuning).
    pub placement: bool,
    /// How long, in nanoseconds, a member must keep a gain of at least 20% over the leader
    /// before placement moves the leader to it. Default 3 minutes.
    pub placement_sustain: u64,
    /// After any change of the leader order, how long, in nanoseconds, placement leaves it
    /// alone. Default 10 minutes.
    pub placement_hold: u64,
    /// Largest chunk of forwarded entries, in encoded bytes, that travels inline to the
    /// member this replica hands entries to. A larger chunk goes by reference: its content
    /// goes to every member directly as a data batch and the forward names it, so the leader
    /// stops carrying it to every recorder (#172). At least 64; values at or above
    /// `max_batch_bytes` keep every chunk inline. Per replica: members may differ. Default
    /// `1024`; see [`guide::tuning`](crate::guide::tuning) for raising or disabling (`u32::MAX`)
    /// it.
    pub inline_batch_bytes: u32,
    /// Per-origin byte budget for unpinned data batches in the content store. When `None`
    /// (default), sized once from `2 * max_batch_bytes * max_in_flight_slots` (16 MiB at the
    /// default limits). Set explicitly to size the content store independently of
    /// `max_in_flight_slots` (for example, at least twice an application's per-replica
    /// admission budget); at least `max_batch_bytes`. Never shrinks when
    /// [`crate::Replica::set_in_flight_slots`] lowers active concurrency at runtime.
    pub content_cache_bytes: Option<u32>,
    /// Whether this replica tunes its active `in_flight_slots` online within
    /// `1..=max_in_flight_slots` while leading (#175). Starts at `1` and adjusts across a
    /// power-of-two ladder using batch-cap saturation, demand floor, and cluster tail
    /// latency (leader residence plus live follower lag). Local to the leader: members may
    /// differ. Off by default.
    pub tune_in_flight_slots: bool,
    /// How often, in nanoseconds, a replica outside the latest epoch polls a voting member
    /// (`CatchUp`) to keep following the log indefinitely while idle (#157). `0` (the default)
    /// disables background polling; set it (for example to `retransmit_interval`) on
    /// non-voting observer replicas or on joining replicas that should catch up before a
    /// membership change includes them. Polling stops automatically once the replica becomes a
    /// member. Per replica.
    pub follow_interval: u64,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("cluster_id", &self.cluster_id)
            .field("id", &self.id)
            .field("members", &self.members)
            .field("seed", &"[redacted]")
            .field("max_batch_bytes", &self.max_batch_bytes)
            .field("max_message_bytes", &self.max_message_bytes)
            .field("max_in_flight_slots", &self.max_in_flight_slots)
            .field("max_outstanding_proposals", &self.max_outstanding_proposals)
            .field("retransmit_interval", &self.retransmit_interval)
            .field("hedge_min", &self.hedge_min)
            .field("hedge_max", &self.hedge_max)
            .field("leader_order", &self.leader_order)
            .field("placement", &self.placement)
            .field("placement_sustain", &self.placement_sustain)
            .field("placement_hold", &self.placement_hold)
            .field("inline_batch_bytes", &self.inline_batch_bytes)
            .field("content_cache_bytes", &self.content_cache_bytes)
            .field("tune_in_flight_slots", &self.tune_in_flight_slots)
            .field("follow_interval", &self.follow_interval)
            .finish()
    }
}

impl Config {
    /// A configuration with default limits and timers (see the table in
    /// [`guide::tuning`](crate::guide::tuning)): 1 MiB batches, 16 MiB messages, 8 slots in
    /// flight, 4096 outstanding proposals, 50 ms retransmission, hedging between 20 ms and
    /// 1 s, leaders by id.
    #[must_use]
    pub fn new(cluster_id: [u8; 16], id: NodeId, members: Vec<NodeId>, seed: [u8; 32]) -> Self {
        Self {
            cluster_id,
            id,
            members,
            seed,
            max_batch_bytes: 1 << 20,
            max_message_bytes: 16 << 20,
            max_in_flight_slots: 8,
            max_outstanding_proposals: 4096,
            retransmit_interval: 50 * MILLI,
            hedge_min: 20 * MILLI,
            hedge_max: 1000 * MILLI,
            leader_order: Vec::new(),
            placement: false,
            placement_sustain: 180_000 * MILLI,
            placement_hold: 600_000 * MILLI,
            inline_batch_bytes: 1024,
            content_cache_bytes: None,
            tune_in_flight_slots: false,
            follow_interval: 0,
        }
    }

    /// Unpinned content-store byte budget per origin.
    pub(crate) fn content_cache_cap(&self) -> usize {
        self.content_cache_bytes.map_or_else(
            || {
                (self.max_batch_bytes as usize)
                    .saturating_mul((self.max_in_flight_slots as usize).saturating_mul(2))
            },
            |b| b as usize,
        )
    }

    /// The leader order in effect: `leader_order`, or the members by id.
    pub(crate) fn leaders(&self) -> Vec<NodeId> {
        if self.leader_order.is_empty() {
            let mut order = self.members.clone();
            order.sort_unstable();
            order
        } else {
            self.leader_order.clone()
        }
    }

    /// `cluster_id` as sent on the wire: a custom leader order is mixed in, so members
    /// configured with different orders never exchange messages.
    pub(crate) fn wire_cluster_id(&self) -> [u8; 16] {
        let mut id = self.cluster_id;
        let mut by_id = self.members.clone();
        by_id.sort_unstable();
        if self.leaders() != by_id {
            let fnv = self
                .leader_order
                .iter()
                .flat_map(|n| n.0.to_le_bytes())
                .fold(0xcbf2_9ce4_8422_2325_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3));
            for (b, f) in id[8..].iter_mut().zip(fnv.to_le_bytes()) {
                *b ^= f;
            }
        }
        id
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        let mut sorted = self.members.clone();
        sorted.sort_unstable();
        sorted.dedup();
        let checks = [
            (!self.members.is_empty(), "members must not be empty"),
            (self.members.len() <= crate::schedule::MAX_MEMBERS, "at most 1024 members"),
            (sorted.len() == self.members.len(), "members must be unique"),
            // Room for at least one entry's framing (an empty barrier entry is 29 bytes).
            (self.max_batch_bytes >= 64, "max_batch_bytes must be at least 64"),
            (
                u64::from(self.max_message_bytes) >= 2 * u64::from(self.max_batch_bytes) + MESSAGE_OVERHEAD,
                "max_message_bytes must hold two full batches plus 1 KiB of framing",
            ),
            (self.inline_batch_bytes >= 64, "inline_batch_bytes must be at least 64"),
            (
                self.content_cache_bytes.is_none_or(|b| b >= self.max_batch_bytes),
                "content_cache_bytes must be at least max_batch_bytes",
            ),
            (self.max_in_flight_slots > 0, "max_in_flight_slots must be positive"),
            (
                u64::from(self.max_in_flight_slots) <= crate::schedule::LAG,
                "max_in_flight_slots must be at most 64",
            ),
            (
                self.hedge_max > 0 && self.hedge_min <= self.hedge_max,
                "hedge bounds must satisfy 0 <= hedge_min <= hedge_max, hedge_max > 0",
            ),
            (self.max_outstanding_proposals > 0, "max_outstanding_proposals must be positive"),
            (self.retransmit_interval > 0, "retransmit_interval must be positive"),
            (
                self.leader_order.is_empty() || {
                    let mut order = self.leader_order.clone();
                    order.sort_unstable();
                    order == sorted
                },
                "leader_order must list every member exactly once",
            ),
        ];
        match checks.iter().find(|(ok, _)| !ok) {
            Some((_, why)) => Err(Error::InvalidConfig(why)),
            None => Ok(()),
        }
    }
}

/// Something that happened outside the replica, fed with [`crate::Replica::handle`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Input {
    /// A network message from a peer, exactly as received.
    Message(Bytes),
    /// Every [`Action::Persist`] with an id up to and including `id` is durable.
    Persisted(PersistId),
    /// Persisting `id` failed. The replica fences itself: it reports outstanding proposals
    /// as [`Action::Dropped`], ignores further events and refuses requests with
    /// [`Error::Fenced`]. Restart it from its durable records.
    StorageFailed(PersistId),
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

/// A message to send to one peer.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
pub struct Outbound {
    /// Destination replica.
    pub to: NodeId,
    /// Encoded message.
    pub frame: crate::frame::Frame,
}

impl Outbound {
    /// Traffic class of this message, for transports that separate streams per peer.
    #[must_use]
    pub fn class(&self) -> OutboundClass {
        crate::codec::outbound_class(&self.frame)
    }
}

/// Why a local proposal is no longer tracked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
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

/// Work the caller must carry out, in the order returned.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
#[non_exhaustive]
pub enum Action {
    /// Durably append `records` after every earlier `Persist`, then send `then`, then
    /// report [`Input::Persisted`]. Never send `then` before `records` are durable.
    Persist {
        /// Completion token to report back.
        id: PersistId,
        /// Opaque records; hand all of them back, in order, to [`crate::Replica::new`] on restart.
        records: Vec<crate::frame::Frame>,
        /// Messages gated on this write.
        then: Vec<Outbound>,
        /// Replace every previously persisted record with `records` (atomically, e.g.
        /// write-new-then-rename) instead of appending. Emitted after compaction.
        replace: bool,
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
#[cfg_attr(feature = "model", derive(Hash))]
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
    /// Decided batches whose entries could not be decoded (committed as empty). Always 0
    /// unless replicas run incompatible versions.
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

/// Why a call was refused. A refused call changes nothing in the replica.
///
/// | Kind | Variants | What to do |
/// |---|---|---|
/// | Backpressure | [`Busy`](Error::Busy), [`ReconfigurationPending`](Error::ReconfigurationPending) | Retry later. |
/// | Bad input | [`InvalidConfig`](Error::InvalidConfig), [`PayloadTooLarge`](Error::PayloadTooLarge), [`InvalidCoreState`](Error::InvalidCoreState) | Fix the argument. |
/// | Storage | [`CorruptRecord`](Error::CorruptRecord), [`Fenced`](Error::Fenced) | Repair or restore the data; restart. |
/// | Identity exhaustion | [`RequestIdExhausted`](Error::RequestIdExhausted) | Restart from durable records. |
/// | Driver bug | [`NotDrained`](Error::NotDrained), [`UnknownPersistId`](Error::UnknownPersistId) | Fix the event loop ([`guide::driving`](crate::guide::driving)). |
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The configuration (or a proposed membership) breaks a documented rule; the message
    /// names it.
    InvalidConfig(&'static str),
    /// A durable record handed to [`crate::Replica::new`] is corrupt; `index` is its position.
    CorruptRecord {
        /// Position in the records passed in.
        index: usize,
    },
    /// [`Config::max_outstanding_proposals`] local proposals are already waiting; retry after
    /// some commit.
    Busy,
    /// The payload alone does not fit in one batch ([`Config::max_batch_bytes`]).
    PayloadTooLarge,
    /// The replica fenced itself after [`Input::StorageFailed`]; restart it.
    Fenced,
    /// Actions from the previous call were not taken with
    /// [`poll_actions`](crate::Replica::poll_actions); this call did nothing.
    NotDrained,
    /// `Persisted` named an id that was never issued or was already reported.
    UnknownPersistId,
    /// The core state passed to `compact` or `install_snapshot` is malformed or does not
    /// match the slot it claims to cover.
    InvalidCoreState,
    /// A membership change is still waiting to take effect; propose the next one after its
    /// [`Action::Reconfigured`] slot is committed.
    ReconfigurationPending,
    /// This incarnation has used all ids for reads or logged requests (2^63 of each).
    /// Restart from durable records to obtain a new incarnation; never reset its storage.
    RequestIdExhausted,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidConfig(why) => write!(f, "invalid config: {why}"),
            Error::CorruptRecord { index } => write!(f, "durable record {index} is corrupt"),
            Error::Busy => f.write_str("too many outstanding proposals"),
            Error::PayloadTooLarge => f.write_str("payload exceeds max_batch_bytes"),
            Error::Fenced => f.write_str("replica is fenced after a storage failure"),
            Error::NotDrained => f.write_str("poll_actions must drain actions before the next call"),
            Error::UnknownPersistId => f.write_str("unknown persist id"),
            Error::InvalidCoreState => f.write_str("invalid core state"),
            Error::ReconfigurationPending => f.write_str("a membership change has not taken effect yet"),
            Error::RequestIdExhausted => {
                f.write_str("request id space exhausted; restart from durable records")
            }
        }
    }
}

impl core::error::Error for Error {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wire_identity_is_stable_across_versions() {
        let members = alloc::vec![NodeId(0), NodeId(1), NodeId(2)];
        let mut cfg = Config::new([7; 16], NodeId(0), members, [1; 32]);
        assert_eq!(cfg.wire_cluster_id(), [7; 16], "the default order leaves the id as configured");
        cfg.leader_order = alloc::vec![NodeId(2), NodeId(0), NodeId(1)];
        // Replicas of different versions must agree on this mix, so it is pinned.
        let mut expected = [7u8; 16];
        expected[8..].copy_from_slice(&[0x61, 0x1e, 0x70, 0x7b, 0x15, 0x0b, 0xf3, 0x99]);
        assert_eq!(cfg.wire_cluster_id(), expected);
    }

    #[test]
    fn config_debug_redacts_seed() {
        let cfg = Config::new([7; 16], NodeId(0), alloc::vec![NodeId(0)], [0xAB; 32]);
        let formatted = alloc::format!("{cfg:?}");
        assert!(formatted.contains("[redacted]"), "{formatted}");
        assert!(formatted.contains("cluster_id"), "{formatted}");
        assert!(formatted.contains("follow_interval"), "{formatted}");
        assert!(!formatted.contains("171, 171, 171"), "{formatted}");
    }
}
