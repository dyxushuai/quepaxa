# examples

```sh
cargo run -p quepaxa --example cluster
cargo run -p quepaxa --example restart
cargo run -p quepaxa --example membership
```

## Overview
Runnable multi-node example programs demonstrating normal cluster writes and reads, dynamic membership reconfiguration and retirement, and crash recovery with snapshots over the shared `common` in-memory driver.

## Interface
- `[cluster.rs:main]`: 3-replica example exercising leader/follower proposals, log agreement, linearizable `read_barrier`, and `Metrics`.
- `[membership.rs:main]`: 4-replica example exercising `propose_reconfiguration`, `LAG` epoch activation, removed-replica `Action::Retired`, and post-removal leadership.
- `[restart.rs:main]`: 3-replica example exercising `crash`/`restart` recovery, `snapshot_and_compact`, automatic restart catch-up via `SnapshotNeeded`, and post-recovery linearizable `read_barrier`.
- Subdirectories:
  - `./common/README.md`: Shared in-memory `Cluster` and `Node` sans-IO driver.

## Invariants
- `[cluster.rs:main]`: Asserts every replica applies the exact same `applied` entries and each origin sees `Action::Committed` once per own proposal.
- `[membership.rs:main]`: Asserts epoch 1 activates with ordered members `[NodeId(3), NodeId(1), NodeId(2)]` and node 0 reports `Action::Retired` before shutting down.
- `[restart.rs:main]`: Asserts restarted and snapshot-caught-up nodes match node 0's `applied` log prefix without gaps or duplicates.

## Side Effects
- `[cluster.rs:main]`, `[membership.rs:main]`, `[restart.rs:main]`: Execute in-memory `Cluster` simulations and write status summaries to stdout.

## Verification
- Run: `cargo test -p quepaxa --examples` (or `cargo run -p quepaxa --example <cluster|membership|restart>`)
