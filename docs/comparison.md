# How quepaxa compares

This page compares `quepaxa` (`1.0.0-rc.3`) against `OpenRaft` (`0.10.1`), `etcd` (`v3.7.2`),
and classic Raft or Multi-Paxos designs, and documents clear boundaries for when not to use
it.

Full raw tables, disk regimes, and reproduction commands live in
[docs/benchmarks.md](benchmarks.md).

## Feature comparison

| Dimension | `quepaxa` (`1.0.0-rc.3`) | `OpenRaft` (`0.10.1`) | `etcd` (`v3.7.2`) |
|---|---|---|---|
| Protocol | QuePaxa (1-RTT fast path + hedging) | Raft (Pre-Vote, pipelined `StreamAppend`) | Raft (bbolt + WAL) |
| Failover | No lease or elections; quorum hedging | Leader lease (`election_timeout_max`) + elections | Election timeout + leader campaign |
| Write path | Adaptive slot pipeline; indirect `Data` above 1 KiB | Single-leader `StreamAppend`; inline values | Single-leader proposal pipeline |
| Linearizable reads | Any replica, 1 quorum round, clock-free | Leader `ReadIndex` / `LeaseRead` | Quorum / linearizable read via leader |
| Runtime model | Sans-IO `#![no_std]` (`bytes` only) | `std` async (`AsyncRuntime`, Tokio default) | Complete Go server daemon |
| Multi-group | Built-in `quepaxa-multi` (`0` idle wakeups, shared WAL) | Single group per `Raft` instance | Single Raft group per cluster |
| Foreign bindings | Frozen C ABI 2.0 (`quepaxa-ffi`, desktop + mobile) | Rust only | gRPC client/server |
| Verification | TLAPS, Verus, model checker, DST, fuzz, Miri | Integration and sim tests, production ecosystem | Production ecosystem, jepsen-style testing |

## Benchmark summary

All measurements below are single-host 16-vCPU VM results with `fsync`ed host `ext4` disks
and emulated WAN links. They are comparative hypotheses for understanding protocol tradeoffs,
not multi-host production SLAs. Rerun on your own hardware before capacity planning.

### QuePaxa vs. OpenRaft (`0.10.1`)

Both `kv-tokio` and `openraft-kv` served the same etcd v3 KV gRPC API with `fsync`ed WALs on
host `ext4`. Numbers are interleaved medians.

| Scenario | QuePaxa | OpenRaft `0.10.1` | Primary reason |
|---|---|---|---|
| LAN `PUT` 50k/s, 17 B (5x) | **6.3 / 12.6 ms** p50/p99, **0 err** | 1,813 / 2,896 ms, 0-21.7k err | Adaptive slot pipeline vs. leader queue |
| LAN Leader `SIGKILL`, 5k/s (5x) | **0 err**, **53 ms** gap | 2,417 err, 519 ms gap | No election timeout or leader lease |
| LAN Leader `SIGSTOP` 200 ms x 4 (5x) | **22.7 ms** p99, **50 ms** gap | 201.9 ms p99, 215 ms gap | Hedging bypasses paused leader |
| LAN `Mixed` 20k/s, 90% GET (5x) | 6.8 / 18.2 ms p50/p99 | **2.9 / 12.9 ms** p50/p99 | OpenRaft leader heartbeat reads |
| WAN 5-region `crash` / `partition` (3x) | **0 err**, **746-778 ms** gap | 2,731-3,336 err, 3.4-5.5 s gap | Deterministic rotation, no lease |
| WAN 5-region 50k/s, 17 B (3x) | **49.9k/s**, **247 ms** p50, **0 err** | 49.9k/s, 3,169 ms p50, 1,967 err | Batch pipeline vs. leader queue |
| WAN 5-region 10k/s, 4 KiB (3x) | 9.4k/s, 16,386 err | **10.0k/s**, **386 ms** p50, **0 err** | Inline log vs. indirect `Data` fetch |
| WAN 5-region adversary, 30k/s (3x) | **30.0k/s**, **605 ms** p50, **0 err** | 22.5k/s, 3,636 ms p50, 453.4k err | Hedging bypasses moving delays |

### Three-way LAN and 50 ms RTT / 1% loss WAN (`quepaxa` vs. `openraft` vs. `etcd`)

Single 15 s run per cell, 3 nodes, 17 B payloads, 16 connections, host `ext4` disk.

| Profile | Workload | `quepaxa` p50 / p99 | `openraft` p50 / p99 | `etcd` p50 / p99 |
|---|---|---|---|---|
| LAN | Steady 5k/s (100% PUT) | 6.98 / 12.16 ms | **5.02 / 8.51 ms** | 8.78 / 17.64 ms |
| LAN | Mixed 5k/s (90% GET) | 4.21 / 9.76 ms | **1.34 / 5.33 ms** | 4.04 / 14.13 ms |
| WAN (50 ms, 1% loss) | Steady 1k/s (100% PUT) | 111.09 / 202.02 ms | **107.46 / 194.17 ms** | 151.97 / 419.26 ms |
| WAN (50 ms, 1% loss) | Mixed 5k/s (90% GET) | 140.16 / 338.40 ms | **110.72 / 196.51 ms** | 146.99 / 351.73 ms |

All three systems sustained 100% of offered throughput with `0` errors and `0` unanswered
requests in these cells.

### Single-node core and multi-group WAL scaling

- **Core propose-to-commit (in-memory CPU only):** `5.1 us` unpipelined, `332 ns` pipelined.
- **CPU-bound tmpfs cluster:** `99.8k ops/s` at `0.58 ms` p50.
- **Shared WAL coalescing (`multi-bench`):** `148.56x` to `228.40x` commits per `fsync`,
  reaching `165k-169k commits/s` on 32-group `io_uring` coalescing benchmarks.
- **Idle-group quiescence:** `0` timer wakeups and `0.001%` CPU across `1,024` idle groups.
- **Snapshot isolation:** Concurrent catch-up of 8 neighbor groups (`~64.3 MiB`) left
  foreground `GroupId(1)` p99 latency at `5.04 ms` vs. `5.01 ms` baseline (`1.01x`).

## When not to use quepaxa

Do not pick `quepaxa` when any of the following match your requirements:

1. **Byzantine or untrusted voting members.** `quepaxa` is a crash-recovery protocol only.
   Replicas with a valid `cluster_id` and `NodeId` are trusted not to forge conflicting votes
   or equivocate maliciously. See [SECURITY.md](../SECURITY.md).
2. **Vote-only witness deployments.** Witness nodes that vote without storing state or entries
   are not supported.
3. **Read-dominated LAN clusters where leader-lease reads fit.** On 90% GET LAN workloads,
   Raft engines using leader-lease or leader-heartbeat reads avoid a quorum round
   (`OpenRaft` `2.9 ms` vs. `6.8 ms` p50 at 20k/s; `1.34 ms` vs. `4.21 ms` p50 at 5k/s).
4. **WAN workloads dominated by large (`>= 4 KiB`) payloads.** Because `quepaxa` switches to
   indirect `DataId` fetching above `inline_batch_bytes` (default `1 KiB`), inline Raft
   replication outperformed it on the 5-region 4 KiB WAN test (`OpenRaft` `10.0k/s`, `0` err
   vs. `9.4k/s`, `16,386` err). Tune `inline_batch_bytes` or evaluate an inline-log engine if
   large WAN writes dominate.
5. **Turnkey managed database needs.** `quepaxa` is an embeddable sans-IO library, not a
   packaged distributed database with built-in RPC, RBAC, storage engine, and ops dashboard.
   `examples/kv-tokio` is a reference runtime (`publish = false`). If you need an out-of-the-box
   KV daemon, consider `etcd` or a managed database.
