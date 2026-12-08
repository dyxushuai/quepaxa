//! Configuration for [`crate::MultiShard`].

use crate::budget::SnapshotBudgetConfig;
use crate::types::{MultiError, ShardId};

/// Default per-batch durable byte cap for coalesced [`crate::PersistBatch`] emission (16 MiB).
pub const DEFAULT_MAX_PERSIST_BATCH_BYTES: u64 = 16 * 1024 * 1024;

/// Configuration for one [`crate::MultiShard`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub struct MultiShardConfig {
    /// Logical identifier of this shard within the host.
    pub shard_id: ShardId,
    /// Total number of shards in the host (must be `>= 1`).
    pub num_shards: usize,
    /// Maximum staged actions drained per group per [`crate::MultiShard::poll_actions`] turn.
    pub max_ops_per_group_turn: usize,
    /// Per-group limit on outstanding local proposals before [`MultiError::GroupBusy`].
    pub max_group_outstanding_proposals: usize,
    /// Per-group limit on outstanding proposal payload bytes before [`MultiError::GroupBusy`].
    pub max_group_outstanding_bytes: u64,
    /// Shard-wide limit on outstanding local proposals for `Normal` groups ([`MultiError::ShardBusy`]).
    pub max_shard_outstanding_proposals: usize,
    /// Shard-wide limit on outstanding proposal bytes for `Normal` groups ([`MultiError::ShardBusy`]).
    pub max_shard_outstanding_bytes: u64,
    /// Soft byte cap used to split coalesced [`crate::PersistBatch`]es (always admits >= 1 group).
    pub max_persist_batch_bytes: u64,
    /// Retained in-memory slot threshold triggering [`crate::MultiAction::RecommendCompact`].
    pub straggler_retained_slots: u64,
    /// Durable record byte threshold since last compaction triggering `RecommendCompact`.
    pub straggler_durable_bytes: u64,
    /// Minimum cooldown between consecutive compaction recommendations for one group, in ns.
    pub straggler_cooldown_ns: u64,
    /// Maximum idle observer polls executed per [`crate::MultiShard::handle_timeout`] call.
    pub max_observer_polls_per_tick: usize,
    /// Backoff applied when deferring excess idle observer polls, in ns (`>= 1`).
    pub observer_poll_backoff_ns: u64,
    /// Default global snapshot budget configuration.
    pub snapshot_budget: SnapshotBudgetConfig,
}

impl Default for MultiShardConfig {
    fn default() -> Self {
        Self {
            shard_id: ShardId(0),
            num_shards: 1,
            max_ops_per_group_turn: 64,
            max_group_outstanding_proposals: 4096,
            max_group_outstanding_bytes: 64 * 1024 * 1024,
            max_shard_outstanding_proposals: 65536,
            max_shard_outstanding_bytes: 512 * 1024 * 1024,
            max_persist_batch_bytes: DEFAULT_MAX_PERSIST_BATCH_BYTES,
            straggler_retained_slots: 4096,
            straggler_durable_bytes: 64 * 1024 * 1024,
            straggler_cooldown_ns: 5_000_000_000,
            max_observer_polls_per_tick: 32,
            observer_poll_backoff_ns: 50_000_000,
            snapshot_budget: SnapshotBudgetConfig::default(),
        }
    }
}

impl MultiShardConfig {
    /// Creates a [`MultiShardConfig`] with defaults for `shard_id` out of `num_shards`.
    #[must_use]
    pub fn new(shard_id: ShardId, num_shards: usize) -> Self {
        Self { shard_id, num_shards, ..Self::default() }
    }

    /// Validates shard configuration bounds.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::InvalidConfig`] if `num_shards == 0`, `shard_id.0 as usize >= num_shards`,
    /// or any turn/backpressure/batch/observer bound is zero.
    pub fn validate(&self) -> Result<(), MultiError> {
        if self.num_shards == 0 {
            return Err(MultiError::InvalidConfig("num_shards must be at least 1"));
        }
        if (self.shard_id.0 as usize) >= self.num_shards {
            return Err(MultiError::InvalidConfig("shard_id must be less than num_shards"));
        }
        if self.max_ops_per_group_turn == 0 {
            return Err(MultiError::InvalidConfig("max_ops_per_group_turn must be positive"));
        }
        if self.max_group_outstanding_proposals == 0 || self.max_group_outstanding_bytes == 0 {
            return Err(MultiError::InvalidConfig("group outstanding limits must be positive"));
        }
        if self.max_shard_outstanding_proposals == 0 || self.max_shard_outstanding_bytes == 0 {
            return Err(MultiError::InvalidConfig("shard outstanding limits must be positive"));
        }
        if self.max_persist_batch_bytes == 0 {
            return Err(MultiError::InvalidConfig("max_persist_batch_bytes must be positive"));
        }
        if self.max_observer_polls_per_tick == 0 || self.observer_poll_backoff_ns == 0 {
            return Err(MultiError::InvalidConfig("observer throttle limits must be positive"));
        }
        Ok(())
    }
}
