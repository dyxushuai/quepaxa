# Operations and multi-group runbook

This runbook connects single-group cluster operations, multi-group shard coordination, and `examples/kv-tokio` production deployment settings. For core concepts, tuning parameters, and protocol internals, see:

- Core operations and `Config` tuning: [`crates/quepaxa/docs/operations.md`](../crates/quepaxa/docs/operations.md) and [`crates/quepaxa/docs/tuning.md`](../crates/quepaxa/docs/tuning.md)
- Multi-group shard driving, snapshots, and lifecycle: [`crates/quepaxa-multi/docs/driving.md`](../crates/quepaxa-multi/docs/driving.md), [`crates/quepaxa-multi/docs/snapshots.md`](../crates/quepaxa-multi/docs/snapshots.md), and [`crates/quepaxa-multi/docs/lifecycle.md`](../crates/quepaxa-multi/docs/lifecycle.md)
- Transport, TLS, and WAL recovery: [`docs/transport.md`](transport.md), [`docs/durability.md`](durability.md), and [`SECURITY.md`](../SECURITY.md)

## Multi-group host topology (`quepaxa-multi` and `kv-tokio`)

- **Exclusive shard ownership.** `shard_for` hashes `cluster_id[0..8]` (`GroupId` little-endian), keeping each group pinned to one single-owner `MultiShard` worker thread even as `Config::wire_cluster_id()` mixes sorted `members`, `max_batch_bytes`, and custom `leader_order` into `cluster_id[8..16]`.
- **Inbound isolation and QoS.** `ShardRouter::dispatch` uses non-blocking `try_send` per shard, and `PeerLink` separates `Control`, `Consensus`, `Bulk`, and `Snapshot` traffic with reserved high-priority queues (`HI_QUEUE`, `HI_DATA_QUEUE`) for `GroupPriority::High` groups.
- **Snapshot throttling.** `SnapshotBudget` bounds concurrent transfers and inflight bytes (`max_waiters` deduplicated by `(group, peer)`), and `kv-tokio` streams multi-group snapshots in `4 MiB` `GroupSnapshotChunk` frames decoupled from `MAX_FRAME` (`64 MiB`).
- **Online split and merge.** `kv-tokio` replicates `Request::Split`, `Request::MergeFreeze`, `Request::MergeUnfreeze`, and chunked `Request::AbsorbChunk` through the consensus log. Merge drains wait for a `read_barrier` and durable `AbsorbChunk` apply before retiring and tombstoning the source group, and aborted merges propose `MergeUnfreeze` to restore writability. Staged absorb state persists inside `GroupMeta` snapshots (`META_FLAG_STAGED_ABSORBS`) so compaction stays safe during in-flight merges.

## Production runtime checklist (`examples/kv-tokio`)

1. **Bootstrap vs. restart.** Pass `--bootstrap` only when creating a fresh cluster on an empty `--data` directory. Omit `--bootstrap` on every subsequent restart.
2. **Transport security.** Configure mTLS credentials (`--tls-ca`, `--tls-cert`, `--tls-key`) where each peer leaf certificate carries SAN URI `urn:quepaxa:node:<id>`. Use `--transport quic` for stream-isolated WAN links. Never ship `insecure-dev-tls` or `--tls-self-signed` to production.
3. **Admin boundary.** Bind cluster control commands (`RECONFIGURE`, `LEADERS`, `SPLIT`, `MERGE`) to a separate private or loopback `--admin-listen` address and require `--admin-token` (non-loopback `--admin-listen` without `--admin-token` is refused unless `--allow-unauthenticated-admin` is passed).
4. **Fresh CSPRNG seed.** Supply 32 fresh bytes from an OS CSPRNG to every `Replica::bootstrap`, `Replica::new`, and `qpx_config_new` call.
5. **Graceful shutdown.** Send `SIGTERM` or `SIGINT` so `kv-tokio` drains in-flight work and flushes WAL state before exiting.

## Seeds and verification profiles

- Deterministic simulation and model-checking suites (`crates/quepaxa-sim`) require `--cfg=quepaxa_model` and run under `--cargo-profile sim` (optimized with `debug_assert!` and overflow checks active); non-model workspace builds exclude `quepaxa-sim` so `Replica` stays non-`Clone` and `quepaxa::inspect` stays uncompiled in production binaries.
- Example smoke runs (`cargo run -p quepaxa --example cluster`, `restart`, `membership`) and scenario smoke (`QPX_SIM_SEEDS=3`) run in `./scripts/check.sh test` and CI; `.github/workflows/nightly.yml` runs on a weekly Sunday schedule (`100,000` `replica_sim` seeds, `100` multi-group/fault seeds, `100,000` proptest cases, and full mutants), whereas release `workflow_dispatch` runs `25,000` `replica_sim` seeds with `run_mutants: false` by default to finish under 20 minutes.
