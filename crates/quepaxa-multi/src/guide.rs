//! Guides to embedding and operating [`MultiShard`](crate::MultiShard) correctly.
//!
//! Read [`driving`] first: it covers the single-owner event loop, `cluster_id[0..8]` routing,
//! `PersistBatch` durability, and `UnknownGroupMessage`.
//!
//! | Chapter | Read it to |
//! |---|---|
//! | [`driving`] | drive [`MultiShard`](crate::MultiShard), route `cluster_id[0..8]`, handle `PersistBatch` and `UnknownGroupMessage` |
//! | [`snapshots`] | throttle transfers with [`SnapshotBudget`](crate::SnapshotBudget), compact stragglers, rebalance windows |
//! | [`lifecycle`] | run online Split and three-phase Merge drains without zombie resurrection |

#[doc = include_str!("../docs/driving.md")]
pub mod driving {}

#[doc = include_str!("../docs/snapshots.md")]
pub mod snapshots {}

#[doc = include_str!("../docs/lifecycle.md")]
pub mod lifecycle {}
