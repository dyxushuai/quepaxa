//! Core value types, group specifications, and error definitions for `quepaxa-multi`.
//!
//! This module is strictly timing-free (FR1–FR4 isolation).

use bytes::Bytes;
use core::fmt;
use quepaxa::Config;

/// Unique logical identifier of a consensus group within a multi-group host.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupId(pub u64);

impl GroupId {
    /// Derives the canonical 16-byte `cluster_id` for this group.
    ///
    /// Encodes `self.0.to_le_bytes()` in bytes `[0..8]` and the fixed magic tag
    /// `b"QMG\x01\0\0\0\0"` in bytes `[8..16]`, keeping `[0..8]` invariant under custom
    /// `leader_order` mixing in [`Config`].
    #[must_use]
    pub const fn to_cluster_id(self) -> [u8; 16] {
        let id = self.0.to_le_bytes();
        [id[0], id[1], id[2], id[3], id[4], id[5], id[6], id[7], b'Q', b'M', b'G', 1, 0, 0, 0, 0]
    }
}

/// Identifier of an exclusive [`crate::MultiShard`] worker within a host.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardId(pub u32);

/// Identifier of a cross-group [`crate::PersistBatch`] issued by a shard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BatchPersistId(pub u64);

/// Identifier of an admitted [`crate::SnapshotPermit`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SnapshotPermitId(pub u64);

/// Scheduling and outbound transmission priority for a consensus group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GroupPriority {
    /// Metadata or control groups prioritized ahead of normal data groups.
    High,
    /// Standard data-shard consensus group.
    #[default]
    Normal,
}

/// Role of the local replica within a co-located consensus group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GroupRole {
    /// Voting member participating in quorums.
    #[default]
    Voter,
    /// Non-voting learner following the log without voting.
    Observer,
}

/// Why a shard recommended compacting a group's log (`MultiAction::RecommendCompact`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum CompactReason {
    /// Retained in-memory decided slots reached `straggler_retained_slots`.
    RetainedSlots,
    /// Durable record bytes appended since the last compaction reached `straggler_durable_bytes`.
    DurableBytes,
}

/// How a child group is initialized when completing an online split (`complete_split`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SplitInit {
    /// Pattern A (recommended): start a fresh child log at `Slot(0)` seeded from the
    /// deterministic application snapshot at `split_slot`.
    Fresh,
    /// Pattern B: initialize the child log at `through + 1` via `Replica::recover_new_cluster`
    /// using the synchronized `(through, core_state)` from the parent split slot.
    FromCoreState {
        /// Last slot covered by `core_state`.
        through: quepaxa::Slot,
        /// Encoded parent `CoreState` taken at `through`.
        core_state: Bytes,
    },
}

/// Registration parameters for creating or recovering a group inside a [`crate::MultiShard`].
#[derive(Clone, Debug)]
pub struct GroupSpec {
    /// Logical group identifier (`config.cluster_id[0..8]` must match `id.0.to_le_bytes()`).
    pub id: GroupId,
    /// Single-group replica configuration.
    pub config: Config,
    /// Local role (`Voter` or `Observer`).
    pub role: GroupRole,
    /// Outbound and admission priority (`High` or `Normal`).
    pub priority: GroupPriority,
}

impl GroupSpec {
    /// Constructs a [`GroupSpec`] with default `Voter` role and `Normal` priority.
    #[must_use]
    pub fn new(id: GroupId, config: Config) -> Self {
        Self { id, config, role: GroupRole::Voter, priority: GroupPriority::Normal }
    }
}

/// Errors returned by [`crate::MultiShard`] operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[must_use]
#[non_exhaustive]
pub enum MultiError {
    /// Shard or group configuration broke a documented invariant.
    InvalidConfig(&'static str),
    /// Underlying single-group [`quepaxa::Error`].
    Replica(quepaxa::Error),
    /// `spec.config.cluster_id[0..8]` did not equal `spec.id.0.to_le_bytes()`.
    ClusterIdMismatch,
    /// A live group with this [`GroupId`] already exists in this shard.
    GroupAlreadyExists(GroupId),
    /// No live group with this [`GroupId`] exists in this shard.
    UnknownGroup(GroupId),
    /// This [`GroupId`] was retired/removed and tombstoned against resurrection.
    Tombstoned(GroupId),
    /// Per-group backpressure limit reached (`max_group_outstanding_proposals` or bytes).
    GroupBusy(GroupId),
    /// Shard-wide backpressure limit reached for `Normal` priority groups.
    ShardBusy,
    /// `handle_persisted` or `handle_storage_failed` named an unknown [`BatchPersistId`].
    UnknownBatchId(BatchPersistId),
    /// `handle_persisted` received an out-of-order completion for `group` (Scheme A strict FIFO).
    OutOfOrderPersist {
        /// Group whose completion arrived out of order.
        group: GroupId,
        /// Next expected replica-local [`quepaxa::PersistId`].
        expected: quepaxa::PersistId,
        /// Actual [`quepaxa::PersistId`] carried by the completed batch entry.
        got: quepaxa::PersistId,
    },
    /// The shard is fenced (`fence_all`) and rejects new mutations.
    Fenced,
    /// A concurrent split or merge lifecycle operation is already active on this group.
    LifecycleConflict(GroupId),
    /// Proposals are paused on this group because a merge drain is in progress.
    GroupMerging(GroupId),
    /// The group is not in the required lifecycle phase for `complete_*` / `cancel_*`.
    InvalidLifecycleState(GroupId),
}

impl From<quepaxa::Error> for MultiError {
    fn from(err: quepaxa::Error) -> Self {
        Self::Replica(err)
    }
}

impl fmt::Display for MultiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(why) => write!(f, "invalid config: {why}"),
            Self::Replica(err) => write!(f, "replica error: {err}"),
            Self::ClusterIdMismatch => {
                f.write_str("config.cluster_id[0..8] must match GroupId and differ on recovery")
            }
            Self::GroupAlreadyExists(id) => write!(f, "group {} already exists", id.0),
            Self::UnknownGroup(id) => write!(f, "unknown group {}", id.0),
            Self::Tombstoned(id) => write!(f, "group {} is tombstoned", id.0),
            Self::GroupBusy(id) => write!(f, "group {} outstanding limit reached", id.0),
            Self::ShardBusy => f.write_str("shard outstanding limit reached"),
            Self::UnknownBatchId(id) => write!(f, "unknown persist batch id {}", id.0),
            Self::OutOfOrderPersist { group, expected, got } => write!(
                f,
                "out-of-order persist for group {}: expected {}, got {}",
                group.0, expected.0, got.0
            ),
            Self::Fenced => f.write_str("shard is fenced"),
            Self::LifecycleConflict(id) => write!(f, "group {} has an active lifecycle operation", id.0),
            Self::GroupMerging(id) => write!(f, "group {} is draining for merge", id.0),
            Self::InvalidLifecycleState(id) => {
                write!(f, "group {} is not in the expected lifecycle state", id.0)
            }
        }
    }
}

impl core::error::Error for MultiError {}
