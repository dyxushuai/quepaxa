//! Multi-group Sans-IO coordinator over [`quepaxa::Replica`].
//!
//! Provides zero-copy packet header routing, single-owner lock-free [`MultiShard`] scheduling,
//! active-only timer management with zero-heartbeat quiescence, cross-group [`PersistBatch`]
//! coalescing, priority-ordered [`OutboundBatch`] aggregation, global [`SnapshotBudget`]
//! throttling, two-tier backpressure, and deterministic apply-site Split / Merge state machines.

#![no_std]
#![warn(clippy::missing_errors_doc, clippy::missing_panics_doc)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

extern crate alloc;

mod budget;
mod lifecycle;
mod metrics;
mod outbound;
mod persist;
mod routing;
mod shard;
mod types;
mod window;

pub use budget::{SnapshotBudget, SnapshotBudgetConfig, SnapshotPermit, SnapshotRequest};
pub use lifecycle::{MergeState, SplitState, balanced_leader_order};
pub use metrics::{GroupStats, MultiMetrics};
pub use outbound::OutboundBatch;
pub use persist::{GroupPersist, PersistBatch};
pub use routing::{RouteTarget, Router, shard_for, shard_for_group};
pub use shard::{MultiAction, MultiShard, MultiShardConfig};
pub use types::{
    BatchPersistId, CompactReason, GroupId, GroupPriority, GroupRole, GroupSpec, MultiError, ShardId,
    SnapshotPermitId, SplitInit,
};
pub use window::{RttCache, WindowCoordinator};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MultiShard>();
    assert_send_sync::<MultiShardConfig>();
    assert_send_sync::<MultiAction>();
    assert_send_sync::<PersistBatch>();
    assert_send_sync::<GroupPersist>();
    assert_send_sync::<OutboundBatch>();
    assert_send_sync::<SnapshotBudget>();
    assert_send_sync::<SnapshotPermit>();
    assert_send_sync::<SnapshotRequest>();
    assert_send_sync::<MultiMetrics>();
    assert_send_sync::<GroupStats>();
    assert_send_sync::<MultiError>();
    assert_send_sync::<Router>();
    assert_send_sync::<RttCache>();
};
