# multi_node

## Overview
Multi-core sharded runtime driving multiple consensus groups (`quepaxa_multi::MultiShard`) across `S` exclusive shard worker threads sharing a segmented group-commit `WalEngine`, global snapshot concurrency/byte budget, and physical RTT probing.

## Interface
- `mod`: `ShardEv`, `group_config_for`, and `start_multi_node` `[mod.rs:start_multi_node]`, `[mod.rs:group_config_for]`.
- `handle`: `MultiNodeConfig` (`new`), `MultiNodeHandle` (`num_shards`, `router`, `wal`, `dispatch_client`, `submit_client`, `create_group`, `split_group`, `merge_group`, `inject_peer_rtt`, `rebalance_windows`, `all_idle`, `wakeup_counts`, `snapshots_installed`, `route_key`, `active_groups`, `shutdown`), and `group_config_for` `[handle.rs:MultiNodeHandle]`.
- `snapshot_coord`: `SnapshotCoordinator` (`new`, `request`, `release_and_notify`, `stats`) and `PermitReleaseGuard` enforcing the shared global `SnapshotBudget` `[snapshot_coord.rs:SnapshotCoordinator]`, `[snapshot_coord.rs:PermitReleaseGuard]`.
- `worker`: `ShardWorker` (`new`, `run`, `run_with_ctrl`, `step`) owning one `MultiShard` and one `MultiApplier` exclusively `[worker.rs:ShardWorker]`.
- `peer_handlers`: `ShardWorker::on_peer`, `ShardWorker::serve_snapshot_with_permit`, and `ShardWorker::on_client` (handling chunked snapshot reassembly up to `MAX_SNAPSHOT_REASSEMBLY_BYTES = 512 MiB` and unknown-peer `RECONFIGURE` checks) `[peer_handlers.rs:ShardWorker::on_peer]`, `[peer_handlers.rs:ShardWorker::on_client]`.
- `io_offload`: `IoOffloader` (`new`, `seed_snapshot`, `shutdown`), `save_fresh_seed`, and `remove_fresh_seed` moving blocking disk snapshot and split-seed writes off shard threads (`QRNG` v2 metadata codec lives in `../multi_apply/meta.rs`) `[io_offload.rs:IoOffloader]`, `[io_offload.rs:save_fresh_seed]`.
- `inbox`: `SHARD_BATCH_CAP` (512), `RecvStatus`, `WalMailbox` (`push`, `drain_into`), `CtrlMailbox` (`push`, `trigger_shutdown`, `is_shutdown`, `drain_into`, `set_idle`, `is_idle`, `wakeup_counts`, `note_snapshot_installed`, `snapshots_installed`), and `ShardInbox` (`new`, `with_ctrl`, `recv`, `drain_remaining`) `[inbox.rs:ShardInbox]`, `[inbox.rs:CtrlMailbox]`.
- `recovery`: `RestoredGroupState` (`Snapshot`, `FreshSeed`), `has_any_group_state`, `load_group_state`, and `load_orphan_split_seeds` `[recovery.rs:load_group_state]`, `[recovery.rs:has_any_group_state]`.
- `lifecycle`: Replicated `Request::Split` / `Request::MergeFreeze` / `Request::AbsorbChunk` lifecycle handlers on `ShardWorker` `[lifecycle.rs:ShardWorker::handle_commit_events]`.
- `router`: `ShardRouter` zero-copy shard dispatch `[router.rs:ShardRouter]`.
- `cli`: `MultiCliArgs`, `spawn_rtt_and_window_task`, `route_client_cmd`, and `run_cli` for multi-shard/multi-group `kv-tokio` CLI execution `[cli.rs:run_cli]`.

## Invariants
- Anti-amnesia startup: `start_multi_node` requires `bootstrap == true` on an empty WAL/group directory and rejects `bootstrap == true` when durable WAL or group state already exists `[mod.rs:start_multi_node]`, `[recovery.rs:has_any_group_state]`.
- Exclusive shard ownership: each `ShardWorker` owns its `MultiShard` and `MultiApplier` on one dedicated thread with zero cross-shard locks; groups route deterministically via `shard_for_group` `[mod.rs:start_multi_node]`, `[worker.rs:ShardWorker]`.
- `CtrlMailbox` and `WalMailbox` are lossless so shutdown, split/merge control messages, and WAL persist outcomes are never dropped even if the bounded `SHARD_CHANNEL_CAP` (`65_536`) event queue fills `[inbox.rs:CtrlMailbox]`, `[inbox.rs:WalMailbox]`.
- `SnapshotCoordinator::release_and_notify`, `PermitReleaseGuard`, and `ShardWorker::run_with_ctrl` shutdown draining re-release undelivered `SnapshotPermit` handles so waiter slots never leak `[snapshot_coord.rs:SnapshotCoordinator::release_and_notify]`, `[worker.rs:ShardWorker::run_with_ctrl]`.
- `IoOffloader` holds a persistent per-group `SnapshotWriter` (seeded from restored snapshots) so concurrent peer and local compaction snapshot writes never overwrite a newer `snapshot.bin` `[io_offload.rs:IoOffloader]`, `[worker.rs:ShardWorker::step]`.
- `save_fresh_seed` atomically writes `seed_kv.tmp` -> `seed_kv.bin` before completing `SplitInit::Fresh`, and `remove_fresh_seed` deletes it once superseded by a compacted `snapshot.bin` or group retirement `[io_offload.rs:save_fresh_seed]`, `[io_offload.rs:remove_fresh_seed]`.
- `group_config_for` XORs `base.seed` with `GroupId` bytes and sets `probe_peer_rtt = false`; `spawn_rtt_and_window_task` rebalances windows on every tick and runs plaintext TCP RTT probes only under plaintext TCP (`--transport tcp` without TLS) `[handle.rs:group_config_for]`, `[cli.rs:spawn_rtt_and_window_task]`.

## Side Effects
- Threads & Tasks: Spawns `num_shards` OS worker threads `[mod.rs:start_multi_node]`, background `IoOffloader` disk thread `[io_offload.rs:IoOffloader]`, RTT/window rebalance Tokio task `[cli.rs:spawn_rtt_and_window_task]`, and line-protocol client tasks `[cli.rs:run_cli]`.
- Disk I/O: Opens `<data_dir>/wal` via `WalEngine` and reads/writes/removes `<data_dir>/groups/g-<gid>/{snapshot.bin,seed_kv.bin}` (`QMSN` + `QRNG` v2 metadata) `[mod.rs:start_multi_node]`, `[recovery.rs:load_group_state]`, `[io_offload.rs:IoOffloader]`.
- Network I/O: Binds peer TCP/QUIC and client/admin TCP listeners (`cli::run_cli`), probes peers via TCP connect under plaintext TCP, and sends peer frames and chunked snapshots through `Peers` `[cli.rs:run_cli]`, `[peer_handlers.rs:ShardWorker::serve_snapshot_with_permit]`.

## Verification
- Run: `cargo test -p kv-tokio`
