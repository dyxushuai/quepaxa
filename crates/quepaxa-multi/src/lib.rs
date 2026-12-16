//! High-throughput, low-latency multi-group sans-IO coordinator over [`quepaxa::Replica`].
//!
//! Provides zero-copy packet header routing (`cluster_id[0..8]`), single-owner lock-free
//! [`MultiShard`] scheduling, active-only timer management with zero-heartbeat quiescence,
//! cross-group [`PersistBatch`] coalescing, priority-ordered [`OutboundBatch`] aggregation,
//! global [`SnapshotBudget`] throttling, two-tier backpressure, and deterministic apply-site
//! Split / Merge state machines.
//!
//! # Quick start
//!
//! ```
//! use bytes::Bytes;
//! use quepaxa::{Config, Frame, NodeId, Timestamp};
//! use quepaxa_multi::{
//!     GroupId, GroupSpec, MultiAction, MultiShard, MultiShardConfig, ShardId,
//! };
//!
//! let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1))?;
//! let gid = GroupId(1);
//! let cfg = Config::new(gid.to_cluster_id(), NodeId(0), vec![NodeId(0)], [7; 32]);
//! shard.create_group(Timestamp(0), GroupSpec::new(gid, cfg))?;
//! let pid = shard.propose(Timestamp(1), gid, Bytes::from_static(b"hello"))?;
//!
//! let mut disk = Vec::new();
//! let mut actions = Vec::new();
//! let mut committed = Vec::new();
//! loop {
//!     actions.clear();
//!     shard.poll_actions(&mut actions);
//!     if actions.is_empty() {
//!         break;
//!     }
//!     for action in actions.drain(..) {
//!         match action {
//!             MultiAction::Persist(batch) => {
//!                 for gp in batch.groups {
//!                     if gp.mode.is_replace() {
//!                         disk.clear();
//!                     }
//!                     disk.extend(gp.records.into_iter().map(Frame::into_bytes));
//!                 }
//!                 shard.handle_persisted(Timestamp(2), batch.id)?;
//!             }
//!             MultiAction::Commit { entries, .. } => {
//!                 committed.extend(entries.into_iter().map(|e| e.payload));
//!             }
//!             MultiAction::Committed { id, .. } => assert_eq!(id, pid),
//!             _ => {}
//!         }
//!     }
//! }
//! assert_eq!(committed, [Bytes::from_static(b"hello")]);
//! assert!(shard.is_idle());
//! assert_eq!(shard.next_deadline(), None);
//! # Ok::<(), quepaxa_multi::MultiError>(())
//! ```
//!
//! # Guide
//!
//! Read [`guide::driving`] for the single-owner loop, `cluster_id[0..8]` routing,
//! [`PersistBatch`] coalescing, and [`MultiAction::UnknownGroupMessage`];
//! [`guide::snapshots`] for [`SnapshotBudget`] permits, straggler compaction, and
//! [`WindowCoordinator`]; and [`guide::lifecycle`] for online Split and Merge drains.

#![no_std]
#![warn(clippy::missing_errors_doc, clippy::missing_panics_doc)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

extern crate alloc;

mod budget;
pub mod guide;
mod lifecycle;
mod metrics;
mod outbound;
mod persist;
mod routing;
mod shard;
mod types;
mod window;

pub use budget::{SnapshotBudget, SnapshotBudgetConfig, SnapshotPermit, SnapshotRequest};
pub use lifecycle::{SplitMarker, balanced_leader_order};
pub use metrics::{GroupStats, MultiMetrics};
pub use outbound::OutboundBatch;
pub use persist::{GroupPersist, PersistBatch};
pub use routing::{RouteTarget, Router, shard_for, shard_for_group};
pub use shard::{MultiAction, MultiShard, MultiShardConfig};
pub use types::{
    BatchPersistId, CompactReason, ConfigError, GroupId, GroupPriority, GroupRole, GroupSpec, MultiError,
    ShardId, SnapshotPermitId, SplitInit,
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
    assert_send_sync::<ConfigError>();
    assert_send_sync::<Router>();
    assert_send_sync::<RttCache>();
    assert_send_sync::<SplitMarker>();
};
