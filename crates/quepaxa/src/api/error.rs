//! Public configuration and replica error types.

use core::fmt;

pub use crate::schedule::MembershipError;

/// Why a replica configuration or startup durable check failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ConfigError {
    /// `max_batch_bytes` is below the 64-byte minimum.
    BatchTooSmall,
    /// `max_batch_bytes` exceeds the maximum size whose 3-value recorder record fits in a
    /// `u32` Durable v4 body length (`(u32::MAX - 111) / 3`).
    BatchTooLarge,
    /// `max_message_bytes` is smaller than `2 * max_batch_bytes + 1024`.
    MessageTooSmall,
    /// `inline_batch_bytes` is below the 64-byte minimum.
    InlineBatchTooSmall,
    /// `content_cache_bytes` is smaller than `max_batch_bytes`.
    ContentCacheTooSmall,
    /// `max_in_flight_slots` is `0` or exceeds `64`.
    InFlightSlotsOutOfRange,
    /// `max_outstanding_proposals` is `0`.
    OutstandingProposalsZero,
    /// `max_outstanding_bytes` is smaller than `max_batch_bytes`.
    OutstandingBytesTooSmall,
    /// `retransmit_interval` is zero or exceeds `u64::MAX` nanoseconds.
    InvalidRetransmitInterval,
    /// `hedge_min` / `hedge_max` violate `hedge_min <= hedge_max`, `hedge_max > 0`, or exceed `u64::MAX` nanoseconds.
    InvalidHedgeBounds,
    /// `follow_interval` is `Some(Duration::ZERO)` or exceeds `u64::MAX` nanoseconds.
    InvalidFollowInterval,
    /// `placement.sustain` or `placement.hold` exceeds `u64::MAX` nanoseconds.
    InvalidPlacementInterval,
    /// `durable` passed to [`crate::Replica::new`] is empty; use [`crate::Replica::bootstrap`].
    EmptyDurable,
    /// `Config::cluster_id` matches the recovered `old_core_state` in [`crate::Replica::recover_new_cluster`].
    ClusterIdMismatch,
    /// `Config::leader_order` differs from the one the durable state was built with.
    LeaderOrderMismatch,
    /// Immutable cluster or replica identity (`id`, `cluster_id`, `members`, `max_batch_bytes`,
    /// or `max_message_bytes`) differs from the durable genesis metadata.
    GenesisConfigMismatch,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BatchTooSmall => f.write_str("max_batch_bytes must be at least 64"),
            Self::BatchTooLarge => {
                f.write_str("max_batch_bytes exceeds the Durable v4 3-value recorder record limit")
            }
            Self::MessageTooSmall => {
                f.write_str("max_message_bytes must hold two full batches plus 1 KiB of framing")
            }
            Self::InlineBatchTooSmall => f.write_str("inline_batch_bytes must be at least 64"),
            Self::ContentCacheTooSmall => f.write_str("content_cache_bytes must be at least max_batch_bytes"),
            Self::InFlightSlotsOutOfRange => f.write_str("max_in_flight_slots must be in 1..=64"),
            Self::OutstandingProposalsZero => f.write_str("max_outstanding_proposals must be positive"),
            Self::OutstandingBytesTooSmall => {
                f.write_str("max_outstanding_bytes must be at least max_batch_bytes")
            }
            Self::InvalidRetransmitInterval => {
                f.write_str("retransmit_interval must be positive and fit in u64 nanoseconds")
            }
            Self::InvalidHedgeBounds => f.write_str(
                "hedge bounds must satisfy hedge_min <= hedge_max, hedge_max > 0, and fit in u64 nanoseconds",
            ),
            Self::InvalidFollowInterval => {
                f.write_str("follow_interval must be positive and fit in u64 nanoseconds")
            }
            Self::InvalidPlacementInterval => {
                f.write_str("placement sustain and hold durations must fit in u64 nanoseconds")
            }
            Self::EmptyDurable => f.write_str("durable state is empty; use Replica::bootstrap"),
            Self::ClusterIdMismatch => f.write_str("cluster_id must differ from the recovered core_state"),
            Self::LeaderOrderMismatch => {
                f.write_str("leader_order differs from the one this replica's durable state was built with")
            }
            Self::GenesisConfigMismatch => f.write_str(
                "replica config (id, cluster_id, members, or batch/message limits) differs from durable genesis metadata",
            ),
        }
    }
}

impl core::error::Error for ConfigError {}

/// Why a call was refused. A refused call changes nothing in the replica.
///
/// | Kind | Variants | What to do |
/// |---|---|---|
/// | Backpressure | [`Busy`](Error::Busy), [`ReconfigurationPending`](Error::ReconfigurationPending) | Retry later. |
/// | Bad input | [`InvalidConfig`](Error::InvalidConfig), [`InvalidMembership`](Error::InvalidMembership), [`OutOfRange`](Error::OutOfRange), [`PayloadTooLarge`](Error::PayloadTooLarge), [`InvalidCoreState`](Error::InvalidCoreState) | Fix the argument. |
/// | Storage | [`CorruptRecord`](Error::CorruptRecord), [`Fenced`](Error::Fenced) | Repair or restore the data; restart. |
/// | Identity exhaustion | [`RequestIdExhausted`](Error::RequestIdExhausted) | Restart from durable records. |
/// | Driver bug | [`NotDrained`](Error::NotDrained), [`UnknownPersistId`](Error::UnknownPersistId) | Fix the event loop ([`guide::driving`](crate::guide::driving)). |
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[must_use]
#[non_exhaustive]
pub enum Error {
    /// The configuration (or durable state match) breaks a documented rule.
    InvalidConfig(ConfigError),
    /// A membership list or leader order breaks a membership rule.
    InvalidMembership(MembershipError),
    /// A numeric parameter is outside its allowed range.
    OutOfRange(&'static str),
    /// A durable record handed to [`crate::Replica::new`] is corrupt; `index` is its position.
    CorruptRecord {
        /// Position in the records passed in.
        index: usize,
    },
    /// [`Config::max_outstanding_proposals`](crate::Config::max_outstanding_proposals) local proposals are already waiting; retry after
    /// some commit.
    Busy,
    /// The payload alone does not fit in one batch ([`Config::max_batch_bytes`](crate::Config::max_batch_bytes)).
    PayloadTooLarge,
    /// The replica fenced itself after [`Input::StorageFailed`](crate::Input::StorageFailed); restart it.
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
    /// [`Action::Reconfigured`](crate::Action::Reconfigured) slot is committed.
    ReconfigurationPending,
    /// This incarnation has used all ids for reads or logged requests (2^63 of each).
    /// Restart from durable records to obtain a new incarnation; never reset its storage.
    RequestIdExhausted,
}

impl From<ConfigError> for Error {
    #[inline]
    fn from(err: ConfigError) -> Self {
        Self::InvalidConfig(err)
    }
}

impl From<MembershipError> for Error {
    #[inline]
    fn from(err: MembershipError) -> Self {
        Self::InvalidMembership(err)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidConfig(why) => write!(f, "invalid config: {why}"),
            Error::InvalidMembership(why) => write!(f, "invalid membership: {why}"),
            Error::OutOfRange(why) => write!(f, "out of range: {why}"),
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

impl Error {
    /// Whether retrying later may succeed without restarting or changing arguments.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Busy | Self::ReconfigurationPending)
    }

    /// Whether recovery requires repairing or restarting from durable records.
    #[must_use]
    pub const fn requires_restart(&self) -> bool {
        matches!(self, Self::CorruptRecord { .. } | Self::Fenced | Self::RequestIdExhausted)
    }

    /// Whether the failure indicates a caller event-loop contract violation.
    #[must_use]
    pub const fn is_driver_bug(&self) -> bool {
        matches!(self, Self::NotDrained | Self::UnknownPersistId)
    }
}

impl core::error::Error for Error {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::InvalidConfig(e) => Some(e),
            Self::InvalidMembership(e) => Some(e),
            _ => None,
        }
    }
}
