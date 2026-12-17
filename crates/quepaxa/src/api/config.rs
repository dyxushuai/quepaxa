//! Replica configuration and validation.

use alloc::vec::Vec;
use core::fmt;
use core::time::Duration;

use super::{ConfigError, Error};
use crate::schedule::LeaderOrder;
use crate::types::NodeId;

/// Envelope and proposal framing budget on top of the values a message carries.
const MESSAGE_OVERHEAD: u64 = 1024;
/// Maximum `max_batch_bytes` so a 3-value `Record::Recorder` body (`12 + 3 * (33 + v)`)
/// always fits in Durable v4's `u32` `body_len`.
const MAX_BATCH_BYTES: u32 = (u32::MAX - 111) / 3;

#[inline]
fn fits_u64_ns(d: Duration) -> bool {
    d.as_nanos() <= u128::from(u64::MAX)
}

#[inline]
fn duration_to_ns(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// Source of peer round-trip samples when [`Config::placement`] is enabled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RttSource {
    /// Send per-group `RttProbe` messages between members to measure RTTs and exchange
    /// commit-tail views.
    #[default]
    Probe,
    /// Do not send per-group `RttProbe` messages; rely on externally injected samples
    /// via [`crate::Replica::note_peer_rtt`]. Note: remote peer RTT tables and remote
    /// commit tails are not exchanged via `RttProbe`; `note_peer_rtt` populates local
    /// `self -> peer` RTTs ([`crate::Replica::members`], cold `request_rtt`), while
    /// multi-node `RttView::cost` / `writers_tail` placement moves require [`RttSource::Probe`].
    Injected,
}

/// Leader-placement configuration when [`Config::placement`] is `Some(...)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct PlacementConfig {
    /// How round-trip samples are collected ([`RttSource::Probe`] by default).
    pub rtt_source: RttSource,
    /// How long a member must keep a gain of at least 20% over the leader before placement
    /// moves the leader to it. Default 3 minutes.
    pub sustain: Duration,
    /// After any change of the leader order, how long placement leaves it alone. Default
    /// 10 minutes.
    pub hold: Duration,
}

impl Default for PlacementConfig {
    fn default() -> Self {
        Self {
            rtt_source: RttSource::Probe,
            sustain: Duration::from_secs(180),
            hold: Duration::from_secs(600),
        }
    }
}

impl PlacementConfig {
    /// Creates a placement configuration with the given RTT source, sustain, and hold
    /// durations.
    #[must_use]
    pub const fn new(rtt_source: RttSource, sustain: Duration, hold: Duration) -> Self {
        Self { rtt_source, sustain, hold }
    }
}

/// Validated replica configuration proof token constructed only via [`Config::into_validated`].
#[derive(Clone)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) struct ValidatedConfig(Config);

impl ValidatedConfig {
    #[inline]
    pub(crate) fn as_config(&self) -> &Config {
        &self.0
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn as_config_mut(&mut self) -> &mut Config {
        &mut self.0
    }

    #[inline]
    pub(crate) fn retransmit_interval_ns(&self) -> u64 {
        duration_to_ns(self.0.retransmit_interval)
    }

    #[inline]
    pub(crate) fn hedge_min_ns(&self) -> u64 {
        duration_to_ns(self.0.hedge_min)
    }

    #[inline]
    pub(crate) fn hedge_max_ns(&self) -> u64 {
        duration_to_ns(self.0.hedge_max)
    }

    #[inline]
    pub(crate) fn follow_interval_ns(&self) -> Option<u64> {
        self.0.follow_interval.map(duration_to_ns)
    }

    #[inline]
    pub(crate) fn has_placement(&self) -> bool {
        self.0.placement.is_some()
    }

    #[inline]
    pub(crate) fn probe_peer_rtt(&self) -> bool {
        self.0.placement.is_some_and(|p| p.rtt_source == RttSource::Probe)
    }

    #[inline]
    pub(crate) fn placement_sustain_ns(&self) -> u64 {
        self.0.placement.map_or(0, |p| duration_to_ns(p.sustain))
    }

    #[inline]
    pub(crate) fn placement_hold_ns(&self) -> u64 {
        self.0.placement.map_or(0, |p| duration_to_ns(p.hold))
    }
}

/// Configuration of one replica, checked by [`crate::Replica::new`].
///
/// Every member must use the same `cluster_id`, `members` (the initial membership),
/// `leader_order`, `max_batch_bytes`, and `max_message_bytes`; `seed` must be fresh CSPRNG
/// output on every start, including restarts. [`Config::new`] fills the limits and timers
/// with defaults for a LAN; [`guide::tuning`](crate::guide::tuning) explains each field and
/// when to change it.
///
/// # Examples
///
/// ```
/// use core::time::Duration;
/// use quepaxa::{Config, NodeId};
///
/// let members = vec![NodeId(0), NodeId(1), NodeId(2)];
/// let mut cfg = Config::new(*b"orders-cluster-1", NodeId(1), members, [3; 32]);
/// // A cluster spread over regions with ~150 ms round trips:
/// cfg.retransmit_interval = Duration::from_millis(400);
/// cfg.hedge_max = Duration::from_secs(3);
/// cfg.leader_order = vec![NodeId(1), NodeId(0), NodeId(2)];
/// ```
#[derive(Clone)]
#[cfg_attr(quepaxa_model, derive(Hash))]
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
    /// Cluster-wide: every member must use the same value.
    pub max_message_bytes: u32,
    /// Maximum number of slots this replica may drive concurrently (at most 64). Active
    /// concurrency starts here and may be lowered or raised within `1..=max_in_flight_slots`
    /// at runtime via [`crate::Replica::set_in_flight_slots`].
    pub max_in_flight_slots: u32,
    /// How many local proposals may be pending before [`Error::Busy`].
    pub max_outstanding_proposals: u32,
    /// Maximum total bytes of queued local proposals (and queued forwarded entries) before
    /// [`Error::Busy`] / forward backpressure. When `None` (default), `16 * max_batch_bytes`.
    pub max_outstanding_bytes: Option<u32>,
    /// The shortest wait before an unanswered record request is sent again: a floor, not a
    /// period. The first resend waits this or twice the smoothed round trip of first-step
    /// slots never resent, whichever is longer; each further resend of the same step waits
    /// twice as long as the one before, up to `hedge_max` (or the floor, if that is
    /// longer). The default (50 ms) suits a LAN; across regions set it above the round trip
    /// to the farthest member of a majority, or the first requests are sent twice before a
    /// round trip has been measured. Catch-up, read and probe retries still repeat at this
    /// interval.
    pub retransmit_interval: Duration,
    /// Lower bound of the adaptive hedge delay.
    pub hedge_min: Duration,
    /// Upper bound of the adaptive hedge delay; a quarter of it is used until a commit
    /// latency has been observed. Keep it above the slowest client commit path (through the
    /// leader) or followers hedge routinely, which costs throughput.
    pub hedge_max: Duration,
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
    /// Optional leader placement: while writes flow, members track round trips and write
    /// origins and move the leader to the member that gives writers the lowest commit
    /// latency. Off (`None`) by default. Enable on every member or none. See
    /// [`guide::tuning`](crate::guide::tuning).
    pub placement: Option<PlacementConfig>,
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
    /// How often a replica outside the latest epoch polls a voting member (`CatchUp`) to
    /// keep following the log indefinitely while idle (#157). `None` (the default) disables
    /// background polling; set `Some(d)` (for example `Some(retransmit_interval)`) on
    /// non-voting observer replicas or joining replicas that should catch up before a
    /// membership change includes them. Polling stops automatically once the replica becomes
    /// a member. Per replica.
    pub follow_interval: Option<Duration>,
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
            .field("max_outstanding_bytes", &self.max_outstanding_bytes)
            .field("retransmit_interval", &self.retransmit_interval)
            .field("hedge_min", &self.hedge_min)
            .field("hedge_max", &self.hedge_max)
            .field("leader_order", &self.leader_order)
            .field("placement", &self.placement)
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
            max_outstanding_bytes: None,
            retransmit_interval: Duration::from_millis(50),
            hedge_min: Duration::from_millis(20),
            hedge_max: Duration::from_secs(1),
            leader_order: Vec::new(),
            placement: None,
            inline_batch_bytes: 1024,
            content_cache_bytes: None,
            tune_in_flight_slots: false,
            follow_interval: None,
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

    /// Maximum queued local proposal / forwarded bytes.
    pub(crate) fn outstanding_bytes_cap(&self) -> usize {
        self.max_outstanding_bytes
            .map_or_else(|| (self.max_batch_bytes as usize).saturating_mul(16), |b| b as usize)
    }

    /// Validates `self` and wraps it in a [`ValidatedConfig`] proof token.
    pub(crate) fn into_validated(self) -> Result<ValidatedConfig, Error> {
        self.validate()?;
        Ok(ValidatedConfig(self))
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

    /// `cluster_id` as sent on the wire: sorted `members`, `max_batch_bytes`,
    /// `max_message_bytes`, and any custom `leader_order` are mixed into `id[8..16]`, leaving
    /// `id[0..8]` unchanged.
    pub(crate) fn wire_cluster_id(&self) -> [u8; 16] {
        let mut id = self.cluster_id;
        let mut by_id = self.members.clone();
        by_id.sort_unstable();
        let mut h = 0xcbf2_9ce4_8422_2325_u64;
        let mut feed = |bytes: &[u8]| {
            for &b in bytes {
                h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
            }
        };
        feed(&(by_id.len() as u64).to_le_bytes());
        for n in &by_id {
            feed(&n.0.to_le_bytes());
        }
        feed(&self.max_batch_bytes.to_le_bytes());
        feed(&self.max_message_bytes.to_le_bytes());
        if self.leaders() != by_id {
            feed(&[1]);
            for n in &self.leader_order {
                feed(&n.0.to_le_bytes());
            }
        }
        for (b, f) in id[8..].iter_mut().zip(h.to_le_bytes()) {
            *b ^= f;
        }
        id
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.leader_order.is_empty() {
            LeaderOrder::by_id(&self.members)?;
        } else {
            LeaderOrder::try_new(&self.members, self.leader_order.clone())?;
        }
        let checks = [
            // Room for at least one entry's framing (an empty barrier entry is 29 bytes).
            (self.max_batch_bytes >= 64, ConfigError::BatchTooSmall),
            (self.max_batch_bytes <= MAX_BATCH_BYTES, ConfigError::BatchTooLarge),
            (
                u64::from(self.max_message_bytes) >= 2 * u64::from(self.max_batch_bytes) + MESSAGE_OVERHEAD,
                ConfigError::MessageTooSmall,
            ),
            (self.inline_batch_bytes >= 64, ConfigError::InlineBatchTooSmall),
            (
                self.content_cache_bytes.is_none_or(|b| b >= self.max_batch_bytes),
                ConfigError::ContentCacheTooSmall,
            ),
            (
                self.max_in_flight_slots > 0 && u64::from(self.max_in_flight_slots) <= crate::schedule::LAG,
                ConfigError::InFlightSlotsOutOfRange,
            ),
            (
                self.hedge_max > Duration::ZERO
                    && self.hedge_min <= self.hedge_max
                    && fits_u64_ns(self.hedge_min)
                    && fits_u64_ns(self.hedge_max),
                ConfigError::InvalidHedgeBounds,
            ),
            (self.max_outstanding_proposals > 0, ConfigError::OutstandingProposalsZero),
            (
                self.max_outstanding_bytes.is_none_or(|b| b >= self.max_batch_bytes),
                ConfigError::OutstandingBytesTooSmall,
            ),
            (
                self.retransmit_interval > Duration::ZERO && fits_u64_ns(self.retransmit_interval),
                ConfigError::InvalidRetransmitInterval,
            ),
            (
                self.follow_interval.is_none_or(|d| d > Duration::ZERO && fits_u64_ns(d)),
                ConfigError::InvalidFollowInterval,
            ),
            (
                self.placement.as_ref().is_none_or(|p| fits_u64_ns(p.sustain) && fits_u64_ns(p.hold)),
                ConfigError::InvalidPlacementInterval,
            ),
        ];
        match checks.iter().find(|(ok, _)| !ok) {
            Some((_, err)) => Err(Error::InvalidConfig(*err)),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wire_identity_is_stable_across_versions() {
        let members = alloc::vec![NodeId(0), NodeId(1), NodeId(2)];
        let mut cfg = Config::new([7; 16], NodeId(0), members, [1; 32]);
        let base = cfg.wire_cluster_id();
        assert_eq!(&base[..8], &[7; 8], "shard prefix [0..8] must stay unchanged");
        assert_ne!(base, [7; 16], "members and limits mix into [8..16]");
        // Member order in Config does not alter the wire id; sorted members govern it.
        let mut reordered = cfg.clone();
        reordered.members.reverse();
        assert_eq!(reordered.wire_cluster_id(), base);
        // Distinct member set, max_batch_bytes, max_message_bytes, or custom leader_order isolates [8..16].
        let mut diff_members = cfg.clone();
        diff_members.members.push(NodeId(3));
        assert_eq!(&diff_members.wire_cluster_id()[..8], &[7; 8]);
        assert_ne!(diff_members.wire_cluster_id(), base);
        let mut diff_batch = cfg.clone();
        diff_batch.max_batch_bytes *= 2;
        assert_eq!(&diff_batch.wire_cluster_id()[..8], &[7; 8]);
        assert_ne!(diff_batch.wire_cluster_id(), base);
        let mut diff_msg = cfg.clone();
        diff_msg.max_message_bytes *= 2;
        assert_eq!(&diff_msg.wire_cluster_id()[..8], &[7; 8]);
        assert_ne!(diff_msg.wire_cluster_id(), base);
        cfg.leader_order = alloc::vec![NodeId(2), NodeId(0), NodeId(1)];
        assert_eq!(&cfg.wire_cluster_id()[..8], &[7; 8]);
        assert_ne!(cfg.wire_cluster_id(), base);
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

    #[test]
    fn duration_validation_rejects_zero_and_u64_overflow() {
        let mut bad_follow = Config::new([7; 16], NodeId(0), alloc::vec![NodeId(0)], [1; 32]);
        bad_follow.follow_interval = Some(Duration::ZERO);
        assert_eq!(bad_follow.validate(), Err(Error::InvalidConfig(ConfigError::InvalidFollowInterval)));

        let too_big = Duration::from_nanos(u64::MAX) + Duration::from_secs(1);
        let mut bad_retransmit = Config::new([7; 16], NodeId(0), alloc::vec![NodeId(0)], [1; 32]);
        bad_retransmit.retransmit_interval = too_big;
        assert_eq!(
            bad_retransmit.validate(),
            Err(Error::InvalidConfig(ConfigError::InvalidRetransmitInterval))
        );

        let mut bad_placement = Config::new([7; 16], NodeId(0), alloc::vec![NodeId(0)], [1; 32]);
        bad_placement.placement =
            Some(PlacementConfig::new(RttSource::Probe, too_big, Duration::from_secs(1)));
        assert_eq!(
            bad_placement.validate(),
            Err(Error::InvalidConfig(ConfigError::InvalidPlacementInterval))
        );
    }
}
