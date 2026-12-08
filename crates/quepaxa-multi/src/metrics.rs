//! Multi-group observability counters, gauges, and per-group status views (`FR-M16`).
//!
//! This module is strictly timing-free (FR1–FR4 isolation).

use crate::types::{GroupId, GroupPriority, GroupRole};

/// Counters and gauges for one [`crate::MultiShard`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub struct MultiMetrics {
    /// Packets dropped because `peek_header` rejected them as malformed.
    pub malformed_packets: u64,
    /// Packets dropped silently because they targeted a tombstoned group.
    pub tombstone_drops: u64,
    /// Packets routed to `MultiAction::UnknownGroupMessage`.
    pub unknown_group_messages: u64,
    /// Coalesced `PersistBatch` items emitted via `MultiAction::Persist`.
    pub persist_batches: u64,
    /// Total per-group `GroupPersist` entries carried inside emitted `PersistBatch`es.
    pub persist_groups_coalesced: u64,
    /// Total durable `Frame` records carried inside emitted `PersistBatch`es.
    pub persist_records_coalesced: u64,
    /// Coalesced `OutboundBatch` items emitted via `MultiAction::SendBatch`.
    pub outbound_batches: u64,
    /// Total outbound `Frame`s emitted inside `OutboundBatch`es.
    pub outbound_frames_coalesced: u64,
    /// Straggler compaction recommendations emitted (`MultiAction::RecommendCompact`).
    pub straggler_recommendations: u64,
    /// Proposals rejected due to per-group backpressure (`MultiError::GroupBusy`).
    pub group_busy_rejects: u64,
    /// Proposals rejected due to shard-level backpressure (`MultiError::ShardBusy`).
    pub shard_busy_rejects: u64,
    /// Groups created via `create_group`.
    pub groups_created: u64,
    /// Groups recovered via `recover_group` or `recover_group_cluster`.
    pub groups_recovered: u64,
    /// Groups explicitly removed via `remove_group` or `complete_merge_remove`.
    pub groups_removed: u64,
    /// Groups reported retired via `MultiAction::GroupRetired`.
    pub groups_retired: u64,
    /// Background observer polls deferred by `max_observer_polls_per_tick`.
    pub observer_polls_deferred: u64,
    /// Online split operations started (`begin_split`).
    pub splits_started: u64,
    /// Online split operations completed (`complete_split`).
    pub splits_completed: u64,
    /// Online split operations aborted (`MultiAction::SplitAborted`).
    pub splits_aborted: u64,
    /// Merge drains started (`begin_merge_drain`).
    pub merges_started: u64,
    /// Merge drains completed (`complete_merge_remove`).
    pub merges_completed: u64,
    /// Merge drains aborted (`MultiAction::MergeAborted`).
    pub merges_aborted: u64,
    /// Times `rebalance_in_flight_slots` hit `active_groups >= total_budget` saturation.
    pub window_budget_saturated: u64,
    /// Unhandled [`quepaxa::Action`] variants observed while draining a replica.
    pub unknown_replica_actions: u64,
    /// Gauge: number of currently non-idle groups on this shard.
    pub active_groups: u64,
    /// Gauge: total live groups hosted on this shard.
    pub total_groups: u64,
}

impl MultiMetrics {
    /// Computes a deterministic 64-bit fingerprint of all counters and gauges (`quepaxa_model`).
    #[cfg(quepaxa_model)]
    #[must_use]
    pub fn fingerprint(&self) -> u64 {
        let mut h = quepaxa::inspect::FastHasher::default();
        core::hash::Hash::hash(self, &mut h);
        core::hash::Hasher::finish(&h)
    }
}

/// Point-in-time status snapshot for one hosted consensus group.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct GroupStats {
    /// Group identifier.
    pub id: GroupId,
    /// Local role (`Voter` or `Observer`).
    pub role: GroupRole,
    /// Scheduling priority (`High` or `Normal`).
    pub priority: GroupPriority,
    /// Whether the underlying `Replica::is_idle()` and staged action queue are empty.
    pub is_idle: bool,
    /// Committed log index (`Replica::commit_index`).
    pub commit_index: u64,
    /// Emitted log index (`Replica::emitted_index`).
    pub emitted_index: u64,
    /// Retained in-memory decided slots (`Replica::metrics().retained_slots`).
    pub retained_slots: u64,
    /// Durable record bytes appended since the last compaction or replacement checkpoint.
    pub durable_bytes_since_compact: u64,
    /// Current `Replica::in_flight_slots()`.
    pub in_flight_slots: u32,
    /// Number of local proposals currently in flight on this group.
    pub outstanding_proposals: usize,
    /// Whether this group has fenced after storage failure.
    pub fenced: bool,
}
