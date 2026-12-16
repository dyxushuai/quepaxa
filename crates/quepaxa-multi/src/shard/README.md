# shard

## Overview
Single-owner, lock-free multi-group Sans-IO coordinator (`MultiShard`) and per-group slot state machine implementing zero-copy message routing, two-tier backpressure, cross-group persist and outbound coalescing, active-only timer tracking, straggler compaction recommendations, observer poll throttling, and apply-site Split / three-phase Merge orchestration (`FR-M1`..`FR-M16`).

## Interface
- `[config.rs:MultiShardConfig]`: Per-shard configuration (`shard_id`, `num_shards`, `max_ops_per_group_turn`, per-group/shard outstanding limits, `max_persist_batch_bytes`, straggler thresholds/cooldown, observer poll limits/backoff, `snapshot_budget`), with `Default`, `MultiShardConfig::new`, and `MultiShardConfig::validate`.
- `[mod.rs:MultiAction]`: Host-driver action enum (`Persist`, `SendBatch`, `Commit`, `Committed`, `ReadReady`, `SnapshotNeeded`, `Reconfigured`, `GroupRetired`, `Dropped`, `RecommendCompact`, `UnknownGroupMessage`, `SplitReady`, `SplitAborted`, `MergeDrainReady`, `MergeAborted`, `Replica`) and `is_terminal_report`.
- `[mod.rs:MultiShard]`: Single-owner `Send + Sync` shard coordinator (with internal `pub(crate) GroupSlot` helpers `effective_deadline`, `is_observer`, `has_urgent_observer_work`) exposing `new`, `config`, `metrics`, `group_count`, `contains_group`, `is_idle`, `next_deadline`, `group_stats`, `all_group_stats`, `group_emitted_index`, `group_core_state`, `group_wire_cluster_id`, `route_cluster`, `group_members`, `group_replica_metrics`, and (`#[cfg(quepaxa_model)]`) `fingerprint`.
- `[ops.rs:MultiShard]`: Hot-path methods `propose`, `propose_batch`, `read_barrier`, `propose_reconfiguration`, `propose_leader_order`, `read_barrier_batch`, `handle_message`, `handle_persisted`, `handle_storage_failed`, and `handle_timeout`, plus shared `admit`, `check_admit`, `settle`, and `finish_proposal` helpers.
- `[groups.rs:MultiShard]`: Group lifecycle and RTT/window methods `create_group`, `recover_group`, `recover_group_cluster`, `tombstone_group`, `remove_group`, `compact_group`, `install_snapshot`, `fence_group`, `fence_all`, `note_peer_rtt`, and `rebalance_in_flight_slots`.
- `[lifecycle.rs:MultiShard]`: Online split and merge orchestration methods `begin_split`, `take_split_marker`, `complete_split_with_marker`, `complete_split_follower`, `cancel_split`, `begin_merge_drain`, `complete_merge_remove`, and `cancel_merge`, plus `pub(crate)` callbacks (`on_group_committed`, `on_group_read_ready`, `on_group_dropped`, `abort_lifecycle_on_fence`, `maybe_advance_merge_drain`).
- `[drain.rs:MultiShard::poll_actions]`: Emits coalesced persist batches (capped by `max_persist_batch_bytes`), priority-ordered outbound batches, unknown-group and detached notifications, and bounded round-robin per-group staged actions, using `pub(crate)` accounting helpers (`push_staged`, `release_in_flight_prop`, `sync_group_accounting`, `sync_slot_timer`).

## Invariants
- `[config.rs:MultiShardConfig::validate]`: Enforces `num_shards >= 1`, `shard_id.0 < num_shards`, and strictly positive limits for `max_ops_per_group_turn`, group/shard outstanding proposals/bytes, `max_persist_batch_bytes`, `max_observer_polls_per_tick`, and `observer_poll_backoff_ns`.
- `[mod.rs:MultiShard::is_idle]`: Guarantees `self.is_idle() ==> self.next_deadline().is_none()` (`!self.fenced`, empty `dirty`, `timers.is_empty()`, empty `persist_table`/`outbound`/`unknown_actions`/`detached_actions`, `active_groups == 0`).
- `[groups.rs:MultiShard::register_group]`: Stamps `spec.id.0.to_le_bytes()` into `spec.config.cluster_id[0..8]`, requires `shard_for_group(spec.id, num_shards) == shard_id` (`MultiError::WrongShard`), no duplicate live `GroupId`, and no tombstoned `(GroupId, wire_cluster_id)`; staggers observer `follow_interval` across 16 deterministic buckets.
- `[ops.rs:MultiShard::propose]`: Rejects proposals when shard or slot is fenced (`MultiError::Fenced`), merging (`MultiError::GroupMerging`), over per-group limits (`MultiError::GroupBusy`), or—for `GroupPriority::Normal` only—over shard-wide limits (`MultiError::ShardBusy`).
- `[ops.rs:MultiShard::handle_persisted]`: Enforces strict per-group FIFO `PersistId` ordering (Scheme A), returning `Err(MultiError::OutOfOrderPersist)` before consuming `batch_id` or submitting `Input::Persisted` on out-of-order completions, skips groups removed or fenced before completion, and processes all remaining groups even if one group errors.
- `[ops.rs:MultiShard::handle_timeout]`: Caps non-urgent idle observer polls per tick at `max_observer_polls_per_tick` and defers excess idle observers by `observer_poll_backoff_ns`.
- `[lifecycle.rs:MultiShard]`: Rejects overlapping split/merge lifecycles (`MultiError::LifecycleConflict`), self-merges (`MultiError::SelfMerge`), and lifecycle completions outside valid `GroupLifecycle` phases (`MultiError::InvalidLifecycleState`).
- `[drain.rs:MultiShard::drain_group_actions]`: Drains 100% of `replica.poll_actions` into staging buffers on every driver call so `Replica::actions` never remains non-empty between calls.
- `[drain.rs:MultiShard::poll_actions]`: Preserves causal emission order: `Persist` first, `High`-before-`Normal` `SendBatch`es, `UnknownGroupMessage`s, then round-robin per-group actions bounded by `max_ops_per_group_turn`.

## Side Effects
- `[ops.rs:MultiShard]`, `[groups.rs:MultiShard]`, `[lifecycle.rs:MultiShard]`, `[drain.rs:MultiShard]`: Mutates in-memory `slots`, `router` (active routes and permanent tombstones), active-only `timers` `BTreeSet`, `dirty` queue, `persist_table`, `outbound` batches, `unknown_actions`, `rtt_cache`, `metrics`, and accounting gauges/counters (`now` advances monotonically via `self.now.max(now)`).
- `[ops.rs:MultiShard::handle_storage_failed]`, `[groups.rs:MultiShard::fence_group]`, `[groups.rs:MultiShard::fence_all]`, `[drain.rs:MultiShard::drain_group_actions]`: All fencing paths route through `[groups.rs:MultiShard::fence_slot]` to clear pending persists (`persist_table.remove_pending_for`), call `Replica::fence()`, drain actions, and abort active split/merge lifecycles. `fence_all` also sets shard-wide `fenced = true` and clears `outbound` and `unknown_actions`.
- `[drain.rs:MultiShard::check_straggler]`: Updates `last_compact_rec_at` and stages `MultiAction::RecommendCompact` when `retained_slots` or `durable_bytes_since_compact` exceeds thresholds past `straggler_cooldown_ns`.
- `[mod.rs:MultiShard]`: Pure Sans-IO state machine; performs no direct disk, network, or system-clock I/O.

## Verification
- Run: `cargo test -p quepaxa-multi`
