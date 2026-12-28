# Architecture and design

`quepaxa` implements the [QuePaxa](https://bford.info/pub/os/quepaxa/quepaxa.pdf) (SOSP 2023)
consensus protocol as a layered, acyclic Rust workspace. It separates timing-free consensus
safety from caller-owned networking, timers, and durable storage.

## Crate and runtime layering

```mermaid
flowchart LR
  Host["Host runtime (kv-tokio or C FFI)"] -->|"propose / handle / handle_timeout"| Multi["quepaxa-multi (MultiShard)"]
  Host -->|"single-group calls"| Core["quepaxa (no_std, bytes only)"]
  Multi -->|"per-group Replica"| Core
  FFI["quepaxa-ffi (C ABI 2.0)"] --> Core
  Core -->|"Action::Persist(id, records, then)"| WAL["WAL and snapshots"]
  WAL -->|"Input::Persisted(id), release then[]"| Net["Wire v5 TCP/mTLS or QUIC"]
  Core -->|"Action::Send / Commit / ReadReady"| Host
  Sim["quepaxa-sim (quepaxa_model)"] -.->|"faults and safety oracles"| Core
  Sim -.->|"multi-group faults"| Multi
  Formal["TLA+/TLAPS and Verus"] -.->|"machine-checked safety"| Core
```

| Crate or path | Published | Role | Dependencies |
|---|---|---|---|
| `crates/quepaxa` | Yes (`crates.io`) | `#![no_std]` (`alloc`) sans-IO consensus core (`Replica`, `Config`, `Action`, `Input`) | `bytes` only |
| `crates/quepaxa-multi` | Yes (`crates.io`) | `#![no_std]` single-owner multi-group coordinator (`MultiShard`) with shared WAL batching and Split/Merge | `bytes`, `quepaxa` |
| `crates/quepaxa-ffi` | Yes (`crates.io`) | Stable C ABI 2.0 (`cdylib`, `staticlib`, `rlib`) exporting `qpx_*` handles and `quepaxa.h` | `bytes`, `quepaxa` |
| `crates/quepaxa-sim` | No (`publish = false`) | Deterministic simulators (`Sim`, `MultiSim`), delay-bounded model checker, and `ReadmeDoctests` | `bytes`, `quepaxa`, `quepaxa-multi` |
| `examples/kv-tokio` | No (`publish = false`) | Reference Tokio KV runtime with TCP/mTLS/QUIC, `fsync` / `io_uring` WAL, and etcd v3 gRPC front end | Tokio, tonic, rustls, quinn |

Module dependency graphs inside `quepaxa` and `quepaxa-multi` are strictly acyclic
(lower-triangular), and production Rust files stay within 500 lines. These invariants are
enforced by [`crates/quepaxa/tests/architecture.rs`](../crates/quepaxa/tests/architecture.rs)
and [`crates/quepaxa/tests/verification_invariants.rs`](../crates/quepaxa/tests/verification_invariants.rs).

## Core safety vs. liveness separation

### Timing-free safety core (`FR1` to `FR4`)

The consensus safety modules (`proposer`, `recorder`, `gate`, `log`, `custody`, `entries`,
`schedule`, `dedup`) never read clocks, timers, or timing configuration (`Timestamp`,
`Instant`, `SystemTime`, `Duration`, `hedge_delay`, `retransmit_interval`, `probe_interval`,
`next_deadline`). Safety depends purely on durable state and message ordering.

### Structural persist-before-send gate

`Replica` never transmits a safety-critical message before its required durable records are
fsynced. Instead, it emits:

```text
Action::Persist { id, records, then, .. }
```

The host runtime must:

1. Append (or atomically replace, when `mode` is replace) `records` to durable storage and fsync.
2. Send every frame in `then` to its peer destination only after durability completes.
3. Call `Replica::handle(now, Input::Persisted(id))` and drain `poll_actions` again.

This design is documented in [ADR 0002](adr/0002-persist-before-send.md) and enforced by the
`Gate` state machine so a crash-restarted replica never contradicts previously sent votes or
replies.

### 1-RTT leader fast path and hedged proposers

Each slot runs a 4-phase single-slot register protocol (`step = 4 * round + phase`):

- **Fast path:** The preferred proposer (index 0 of the slot's active leader order) holds
  `LEADER_PRIORITY = u64::MAX` in step 4 after persisting a durable `Reservation` fence. Its
  own proposals commit in 1 round trip with adaptive slot pipelining.
- **No election stalls:** Any follower that forwards an entry to a slow, partitioned, or dead
  leader tracks an adaptive hedge delay `delta`. When the target does not commit in time, the
  follower hedges the proposal with a ChaCha20 priority in `[1, LEADER_PRIORITY - 1]`. No
  exclusive writer lock, leader lease, or election timeout exists.
- **Value elision and indirect data:** Proposals carry a unique `ValueKey`
  `(origin, incarnation, seq)` so `Decided` and `WireProposal` elide duplicate bytes. Batches
  above `Config::inline_batch_bytes` (default `1 KiB`) use out-of-line `DataId` references.

### Clock-free linearizable reads

Any replica can call `Replica::read_barrier(now)` to obtain a linearizable read point in one
quorum round with no log slot allocation, no disk write, and no leader lease clock assumption.
Once the application has applied through the slot returned in `Action::ReadReady`, it may
serve all reads at that barrier.

### Delayed reconfiguration epochs

Membership changes commit as ordinary log entries via `Replica::propose_reconfiguration`.
A reconfiguration decided in slot `s` takes effect in slot `s + 64`, giving every replica an
identical epoch transition point without extra coordination. `Config::leader_order` places the
preferred proposer near a majority, and `RttProbe` can adapt placement across regions.

## Multi-group architecture (`quepaxa-multi`)

`MultiShard` coordinates hundreds or thousands of independent `Replica` groups on a single
owner thread with zero shared mutable locks:

- **Zero-copy routing:** `cluster_id[0..8]` encodes the little-endian `GroupId`, so the
  inbound `ShardRouter` dispatches packets to the owning shard without decoding the full wire
  frame or allocating.
- **Active-only timers:** Idle groups register zero timer wakeups. Across `1,024` idle groups,
  `MultiShard` produces `0` idle wakeups and `0.001%` CPU usage.
- **Cross-group WAL coalescing:** `MultiAction::Persist(PersistBatch)` aggregates records from
  multiple groups into one shared WAL write and `fsync` per batch. `MultiShard` enforces Scheme
  A strict per-group FIFO persist acknowledgements (`next_persist_id` starting at `0`).
- **Priority egress and snapshot isolation:** `OutboundBatch` separates `Control`, `Consensus`,
  `Bulk`, and `Snapshot` traffic. `SnapshotBudget` bounds concurrent snapshot transfers and
  inflight bytes so catch-up traffic does not spike foreground commit latency.
- **Online Split and Merge:** Deterministic apply-site state machines coordinate shard splits
  and merges with clean abort handling (`SplitAborted`) on fence or removal.

## Verification layers

`quepaxa` combines formal methods, systematic testing, and continuous regression ratchets:

- **TLA+ / TLAPS proofs:** Independent specs (`QuePaxa.tla`, `Membership.tla`, `Reads.tla`,
  `Entries.tla`, `Content.tla`) with machine-checked safety proofs, TLC model checking, and
  Rust-to-TLA+ trace validation.
- **Verus deductive proofs:** Verified Rust ports of `gate`, `dedup`, `schedule`,
  `disk_health`, `placement`, `retirement`, `entries`, `recovery`, `follow`, and `content`.
- **Deterministic simulation and model checking:** `quepaxa-sim` runs under
  `RUSTFLAGS="--cfg=quepaxa_model"` with `--cargo-profile sim`, injecting packet loss,
  duplication, reordering, asymmetric partitions, crash-restart with torn tail writes,
  snapshots, and reconfigurations while checking global `G1` to `G6` oracles.
- **Fuzzing, Miri, canaries, and mutation ratchets:** Bolero fuzzing on codecs and parsers,
  Miri on `quepaxa-ffi`, seeded-bug canary patches under `verification/canaries/`, and
  `cargo-mutants` accepted baselines.

## Related documentation

- [Binary formats (Wire v5, Durable v4, CoreState v7, QWAL v1)](formats.md)
- [Durability and WAL runbook](durability.md)
- [Transport, mTLS, and QUIC](transport.md)
- [Design tradeoffs vs. the QuePaxa SOSP 2023 paper](paper-tradeoffs.md)
- [ADR 0002: persist-before-send](adr/0002-persist-before-send.md)
- [Operations and multi-group runbook](operations.md)
- [Glossary](../GLOSSARY.md)
- [Verification suite overview](../verification/README.md)
