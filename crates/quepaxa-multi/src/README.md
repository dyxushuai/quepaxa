# src

## Overview
Core `#![no_std]` implementation of the `quepaxa-multi` multi-group coordinator: value types and errors, zero-copy `cluster_id` shard routing and tombstone tracking, cross-group `PersistBatch` coalescing, priority-ordered `OutboundBatch` aggregation, FIFO `SnapshotBudget` throttling, split and merge state machines, observability metrics, shared `RttCache` and `WindowCoordinator`, embedded `guide` documentation, `#[cfg(kani)]` proof harnesses, and the `MultiShard` coordinator submodule.

## Interface
- `[lib.rs]`: `#![no_std]` crate root re-exporting public types, exposing `pub mod guide` and `#[cfg(kani)] mod multi_proofs`, and statically asserting `Send + Sync` on `MultiShard`, `MultiShardConfig`, `MultiAction`, `PersistBatch`, `GroupPersist`, `OutboundBatch`, `SnapshotBudget`, `SnapshotPermit`, `SnapshotRequest`, `MultiMetrics`, `GroupStats`, `MultiError`, `Router`, and `RttCache`.
- `[guide.rs]`: Public `guide` documentation modules (`driving`, `snapshots`, `lifecycle`) included from `../docs/*.md`.
- `[multi_proofs.rs]`: `#[cfg(kani)]` formal proof harnesses (`window_coordinator_bounds_and_conservation`, `shard_for_ignores_leader_order_bits`, `snapshot_budget_single_request_bounds`, `snapshot_budget_fifo_non_bypass`, `router_retire_sets_permanent_tombstone`, `split_and_merge_state_invariants`).
- `[types.rs]`: `GroupId` (`to_cluster_id`), `ShardId`, `BatchPersistId`, `SnapshotPermitId`, `GroupPriority`, `GroupRole`, `CompactReason`, `SplitInit`, `GroupSpec` (`new`), and `MultiError` (`From<quepaxa::Error>`, `Display`, `core::error::Error`).
- `[routing.rs]`: `shard_for`, `shard_for_group`, `RouteTarget`, and `Router` (`new`, `is_tombstoned`, `register`, `update_route`, `retire`, `lookup`, `len`, `is_empty`).
- `[persist.rs]`: `GroupPersist`, `PersistBatch` (`total_records`, `total_bytes`), `pub(crate) PendingEntry`, and `pub(crate) BatchTable` (`push`, `remove_pending_for`, `take_batch`, `complete`, `is_empty`).
- `[outbound.rs]`: `OutboundBatch` and `pub(crate) OutboundQueue` (`push`, `extend`, `drain`, `is_empty`).
- `[budget.rs]`: `SnapshotBudgetConfig`, `SnapshotRequest`, `SnapshotPermit`, and `SnapshotBudget` (`new`, `request`, `release`, `cancel_group_waiters`, `active_count`, `inflight_bytes`, `queued_len`).
- `[lifecycle.rs]`: `SplitState`, `MergeState`, and `balanced_leader_order`.
- `[metrics.rs]`: `MultiMetrics` (plus `#[cfg(feature = "model")] MultiMetrics::fingerprint`) and `GroupStats`.
- `[window.rs]`: `RttCache` (`new`, `note`, `iter`, `len`, `is_empty`) and `WindowCoordinator::allocate`.
- Subdirectory `./shard`: [./shard/README.md](./shard/README.md) - `MultiShard`, `MultiShardConfig`, `MultiAction`, and all hot-path, lifecycle, and drain methods.

## Invariants
- `[lib.rs]`: Enforces `#![no_std]` (`extern crate alloc`) and denies `unwrap_used`, `expect_used`, and `panic` in non-test builds.
- `[types.rs]`, `[routing.rs]`, `[persist.rs]`, `[outbound.rs]`, `[budget.rs]`, `[metrics.rs]`: Strictly timing-free (`FR1-FR4` isolation; no clock reads).
- `[routing.rs:shard_for]`, `[types.rs:GroupId::to_cluster_id]`: `shard_for` hashes only `cluster_id[0..8]` via SplitMix64 (`0` if `num_shards <= 1`), keeping `shard_for_group(g, n) == shard_for(g.to_cluster_id(), n) == shard_for(replica.wire_cluster_id(), n)` invariant across `leader_order` rotations.
- `[routing.rs:Router::retire]`: Tombstones both `GroupId` and `wire_cluster_id` permanently to block zombie resurrection.
- `[outbound.rs:OutboundQueue]`: Drains `High` priority before `Normal`, ordered by `(normal_tier, to, class_key)` (`Control < Consensus < Bulk`).
- `[budget.rs:SnapshotBudget]`: Admits requests in strict FIFO order (`waiters.is_empty()` required for immediate grant) bounded by `active.len() < max_concurrent` and `(active.is_empty() || inflight_bytes + bytes <= max_inflight_bytes)`.
- `[window.rs:RttCache::note]`: Ignores samples with timestamps older than the stored sample for `peer`.
- `[window.rs:WindowCoordinator::allocate]`: Guarantees `1 <= alloc <= max_slots.max(1)` per active group; saturated calls (`total_budget == 0 || active.len() >= total_budget`) return `1` (`saturated = true`), leftover distribution clamps `max_w = max_slots.max(1)`, and unsaturated calls keep `sum(allocations) <= total_budget`.
- `[lifecycle.rs:balanced_leader_order]`: Deterministically sorts `members` and rotates left by `group.0 % members.len()`.

## Side Effects
- `[routing.rs:Router]`: Mutates `wire_to_group`, `tombstone_clusters`, and `tombstone_groups`.
- `[persist.rs:BatchTable]`, `[outbound.rs:OutboundQueue]`: Mutates staged batch tables and queues and advances `next_id` in `BatchTable`.
- `[budget.rs:SnapshotBudget]`: Mutates `active`, `waiters`, `inflight_bytes`, and `next_id` on `request`, `release`, and `cancel_group_waiters`.
- `[window.rs:RttCache::note]`: Updates cached `(rtt_ns, Timestamp)` entries per `NodeId`.
- Subdirectory side effects: see [./shard/README.md](./shard/README.md).

## Verification
- Run: `cargo test -p quepaxa-multi`, `cargo test -p quepaxa-multi --doc`, and `cargo kani -p quepaxa-multi`
