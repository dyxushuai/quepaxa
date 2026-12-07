# multi_node

## Overview
Multi-core sharded runtime driving multiple consensus groups (`quepaxa_multi::MultiShard`) across `S` exclusive shard worker threads sharing a segmented group-commit `WalEngine`, global snapshot concurrency/byte budget, and physical RTT probing.

## Interface
- `mod`: `ShardEv`, `SnapshotCoordinator` (`new`, `request`, `release_and_notify`, `stats`), `MultiNodeConfig` (`new`), `MultiNodeHandle` (`num_shards`, `router`, `wal`, `snapshot_coordinator`, `submit_client`, `create_group`, `split_group`, `merge_group`, `inject_peer_rtt`, `rebalance_windows`, `all_idle`, `wakeup_counts`, `snapshots_installed`, `shutdown`), `group_config_for`, and `start_multi_node` `[mod.rs:MultiNodeHandle]`, `[mod.rs:start_multi_node]`.
- `worker`: `ShardWorker` (`new`, `run`, `run_with_ctrl`, `step`) owning one `MultiShard` and one `MultiApplier` exclusively `[worker.rs:ShardWorker]`.
- `inbox`: `SHARD_BATCH_CAP` (512), `RecvStatus`, `WalMailbox` (`push`, `drain_into`), `CtrlMailbox` (`push`, `trigger_shutdown`, `is_shutdown`, `drain_into`, `set_idle`, `is_idle`, `wakeup_counts`, `note_snapshot_installed`, `snapshots_installed`), and `ShardInbox` (`new`, `with_ctrl`, `recv`, `drain_remaining`) `[inbox.rs:ShardInbox]`, `[inbox.rs:CtrlMailbox]`.
- `lifecycle`: `RestoredGroupState` (`Snapshot`, `FreshSeed`) and `load_group_state` plus internal split/merge lifecycle handlers `[lifecycle.rs:load_group_state]`.
- `cli`: `spawn_rtt_and_window_task` and `run_cli` for multi-shard/multi-group `kv-tokio` CLI execution `[cli.rs:run_cli]`.

## Invariants
- Exclusive shard ownership: each `ShardWorker` owns its `MultiShard` and `MultiApplier` on one dedicated thread with zero cross-shard locks; groups route deterministically via `shard_for_group` `[mod.rs:start_multi_node]`, `[worker.rs:ShardWorker]`.
- `CtrlMailbox` and `WalMailbox` are lossless so shutdown, split/merge control messages, and WAL persist outcomes are never dropped even if the bounded `SHARD_CHANNEL_CAP` (`65_536`) event queue fills `[inbox.rs:CtrlMailbox]`, `[inbox.rs:WalMailbox]`.
- `SnapshotCoordinator::release_and_notify` and `ShardWorker::run_with_ctrl` shutdown draining immediately re-release any undelivered `SnapshotPermit` so waiter slots never leak `[mod.rs:SnapshotCoordinator::release_and_notify]`, `[worker.rs:ShardWorker::run_with_ctrl]`.
- `save_fresh_seed` atomically writes `seed_kv.tmp` -> `seed_kv.bin` before completing `SplitInit::Fresh`, and `remove_fresh_seed` deletes it once superseded by a compacted `snapshot.bin` or group retirement `[lifecycle.rs:save_fresh_seed]`, `[lifecycle.rs:remove_fresh_seed]`.
- `group_config_for` XORs `base.seed` with `GroupId` bytes and sets `probe_peer_rtt = false` so probing runs once per physical peer in `spawn_rtt_and_window_task` `[mod.rs:group_config_for]`, `[cli.rs:spawn_rtt_and_window_task]`.

## Side Effects
- Threads & Tasks: Spawns `num_shards` OS worker threads `[mod.rs:start_multi_node]`, RTT/window rebalance Tokio task `[cli.rs:spawn_rtt_and_window_task]`, and line-protocol client tasks `[cli.rs:run_cli]`.
- Disk I/O: Opens `<data_dir>/wal` via `WalEngine` and reads/writes/removes `<data_dir>/groups/g-<gid>/snapshot.bin` and `seed_kv.bin` `[mod.rs:start_multi_node]`, `[lifecycle.rs:load_group_state]`, `[worker.rs:ShardWorker::save_group_snapshot]`.
- Network I/O: Binds peer TCP/QUIC and client TCP listeners (`cli::run_cli`), probes peers via TCP connect every `interval`, and sends peer frames/snapshots through `Peers` `[cli.rs:run_cli]`, `[worker.rs:ShardWorker::handle_action]`.

## Verification
- Run: `cargo test -p kv-tokio`
