# multi

## Overview
Configuration, summary reporting, lifecycle fault orchestration, and event-stepping internals for `MultiSim` (`crate::multi::MultiSim`), driving multiple `quepaxa_multi::MultiShard` workers per physical node under deterministic network, disk, crash, compaction, snapshot, and split/merge workloads.

## Interface
- `[config.rs:MultiSimConfig]`: Simulation configuration struct covering cluster topology (`nodes`, `shards_per_node`, `groups`, `observer_nodes`), fault rates (`drop_per_mille`, `drop_matrix`, `dup_per_mille`, `partition_per_mille`, `directed_cuts`, `asymmetric_partition_per_mille`, `crash_per_mille`, `blackout_per_mille`, `blackouts`, `storage_fail_per_mille`, `ooo_persist_per_mille`, `torn_tail_per_mille`), timing, compaction/window settings, `hot_group`, `inject_junk_packets`, `enable_compaction`, `enable_split_merge`, `absent_node`, and `enable_window_rebalance`, plus `MultiSimConfig::calm(seed)` and `MultiSimConfig::hostile(seed)`.
- `[config.rs:MultiSimReport]`: Aggregate report struct containing combined `fingerprint`, per-shard `shard_fingerprints`, `metrics_fingerprints`, and commit, read, batch, drop, compaction, snapshot, split/merge, retirement, timer, crash, storage-failure, `ooo_persist_probed`, `blackouts`, and `torn_tails_recovered` counters.
- `[lifecycle.rs:MultiSim]`: Crate-internal handlers `on_recommend_compact`, `on_split_ready`, `on_merge_drain_ready`, `step_split_merge`, `crash_node`, `blackout`, `restart_node`, and `heal_and_stop_faults`.
- `[step.rs:MultiSim]`: Crate-internal event loop helpers `push`, `chance`, `drain_shard`, `schedule_shard_timer`, Scheme A OOO persist probing/buffering (`try_complete_persist`, `drain_buffered_persists`), and `dispatch`.

## Invariants
- `[step.rs:MultiSim::dispatch]`: Checks `check_shard_invariants` on every shard of every non-crashed node after every dispatched event; panics immediately on `MultiGroupOracle::record_commit` agreement or slot-order violations.
- `[step.rs:MultiSim::schedule_shard_timer]`, `[step.rs:MultiSim::dispatch]`: Ignores stale `PersistDone`, `Timer`, and `SnapshotDone` events whose node is crashed or whose `generation` mismatches; clamps scheduled shard timer deadlines to `at.max(self.now)`.
- `[lifecycle.rs:MultiSim::crash_node]`: Preserves a live voting majority (`crashed_voters * 2 + 2 >= self.cfg.nodes` skips crashing additional voters) and models atomic `replace: true` checkpoints vs. prefix-torn append WAL writes.
- `[lifecycle.rs:MultiSim::restart_node]`: Recovers all `live_specs` from `wal` into fresh `MultiShard`s on `shard_for_group` indices and applies surviving `snapshots` only when `install_snapshot` returns `true`.

## Side Effects
- `[step.rs:MultiSim]`, `[lifecycle.rs:MultiSim]`: Mutates per-node in-memory `wal`, `wal_snap`, `pending_batches`, `pending_replace_snaps`, `snapshots`, `snapshot_budget`, `inflight_writes`, `pending_splits`, `tombstoned`, `live_specs`, `timer_at`, `cut`, `queue`, `oracle`, and simulation metrics; injects faults, malformed packets, proposals, read barriers, and RTT/window updates.

## Verification
- Run: `cargo test -p quepaxa-sim`
