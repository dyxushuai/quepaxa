# quepaxa

[![crates.io](https://img.shields.io/crates/v/quepaxa.svg)](https://crates.io/crates/quepaxa)
[![docs.rs](https://img.shields.io/docsrs/quepaxa)](https://docs.rs/quepaxa)
[![CI](https://github.com/dyxushuai/quepaxa/actions/workflows/ci.yml/badge.svg)](https://github.com/dyxushuai/quepaxa/actions/workflows/ci.yml)
[![MSRV](https://img.shields.io/crates/msrv/quepaxa)](#platforms)
[![no_std](https://img.shields.io/badge/no__std-alloc-blue)](#platforms)
[![license](https://img.shields.io/crates/l/quepaxa.svg)](#license)

An open-source Rust implementation of [QuePaxa](https://bford.info/pub/os/quepaxa/quepaxa.pdf)
(SOSP'23), a consensus algorithm for state machine replication whose liveness never depends
on timeouts. Any replica can drive any slot. A leader is only a one-round-trip fast path,
and hedged, randomized proposers keep the replicated log moving when the leader is slow,
partitioned, or gone. QuePaxa is the algorithm behind Cloudflare Research's
[Meerkat](https://blog.cloudflare.com/meerkat-introduction/) global consensus service
([why they chose QuePaxa](https://blog.cloudflare.com/choosing-quepaxa/)).

- **No timeout tuning for availability.** A slow or dead leader costs latency, never a
  stall. There are no elections.
- **Sans-IO and `no_std`.** The core never touches the network, a disk, or a clock. You
  feed it events and carry out the actions it returns on any runtime (Tokio, threads,
  an event loop, or a simulator).
- **Embeddable anywhere.** A frozen C ABI (`1.2`) ships with prebuilt libraries for Linux,
  macOS, Windows, Android, and iOS.
- **Verified continuously.** A machine-checked TLAPS proof shows the protocol never decides
  two values, backed by Verus and Kani proofs, deterministic simulation, delay-bounded model
  checking, fuzzing, Miri, and mutation testing in CI ([details](#guarantees-and-verification)).

## Install

```sh
cargo add quepaxa bytes
```

On `no_std` targets, use `cargo add bytes --no-default-features` for `bytes`.

For multi-group coordination over `quepaxa::Replica`:

```sh
cargo add quepaxa-multi quepaxa bytes
```

See [docs.rs/quepaxa-multi](https://docs.rs/quepaxa-multi) for the multi-group API reference.

From C, C++, Go, Swift or another FFI language: download the prebuilt library for your
platform from the [releases](https://github.com/dyxushuai/quepaxa/releases) and read
[docs.rs/quepaxa-ffi](https://docs.rs/quepaxa-ffi).

## Quick start

A single-member cluster commits on its own. With more members, messages go to peers
(`Action::Send`, and each `Action::Persist`'s `then` once its records are durable) and
their replies come back through `Replica::handle`; the loop is the same.

```rust
use std::collections::VecDeque;

use bytes::Bytes;
use quepaxa::{Action, Config, Frame, Input, NodeId, Replica, Timestamp};

fn main() -> Result<(), quepaxa::Error> {
    // Cluster id, this replica's id, the members, and a fresh random seed per start.
    let cfg = Config::new([7; 16], NodeId(0), vec![NodeId(0)], [42; 32]);
    // Bootstrap a brand-new cluster from empty durable storage (use Replica::new on restarts).
    let mut replica = Replica::bootstrap(cfg, Timestamp(0))?;
    let mut disk = Vec::new();
    let mut queue = VecDeque::new();
    let mut buf = Vec::new();

    replica.poll_actions(&mut buf);
    queue.extend(buf.drain(..));
    replica.propose(Timestamp(0), Bytes::from_static(b"set x 1"))?;
    replica.poll_actions(&mut buf);
    queue.extend(buf.drain(..));

    let mut committed = Vec::new();
    while let Some(action) = queue.pop_front() {
        match action {
            // Make the records durable (append + fsync), then send `then`, then report.
            Action::Persist { id, records, then, .. } => {
                disk.extend(records.into_iter().map(Frame::into_bytes));
                assert!(then.is_empty()); // no peers here
                replica.handle(Timestamp(0), Input::Persisted(id))?;
                replica.poll_actions(&mut buf);
                queue.extend(buf.drain(..));
            }
            Action::Send(_out) => { /* deliver out.frame to out.to */ }
            Action::Commit { entries, .. } => {
                // Apply to your state machine, in slot order.
                committed.extend(entries.into_iter().map(|e| e.payload));
            }
            _ => {}
        }
    }
    assert_eq!(committed, [Bytes::from_static(b"set x 1")]);
    Ok(())
}
```

See three replicas exchanging messages in
[`crates/quepaxa/examples/cluster.rs`](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa/examples/cluster.rs),
and read the [guide](https://docs.rs/quepaxa/latest/quepaxa/guide/index.html) for production
integration details.

## QuePaxa compared to Raft and Multi-Paxos

All three replicate a log across `n` replicas and stay available while a majority is up
(`2f + 1` replicas tolerate `f` crashes). In Raft and Multi-Paxos, progress depends on one
leader. When the leader crashes, the cluster waits for an election timeout. When the leader
is slow and still answers heartbeats, it stays leader and every write pays for it. Timeouts
short enough to recover fast cause spurious elections on a jittery wide-area network, so
timeout tuning has no single safe setting.

QuePaxa keeps the leader's one-round-trip fast path in the common case, and never waits
for it. If a slot is not decided in time, other replicas hedge and propose too, and the
protocol still decides one value. A timeout set too short costs extra messages, not
availability. A slow leader costs latency, not a stall. The tradeoff is a more involved
protocol (without the fast path, a round takes up to four phases, and a decision usually
three) and slightly more state per slot.

## Documentation

The API reference on [docs.rs/quepaxa](https://docs.rs/quepaxa) comes with a guide (also
readable in [`crates/quepaxa/docs`](https://github.com/dyxushuai/quepaxa/tree/main/crates/quepaxa/docs)):

| Chapter | What it covers |
|---|---|
| [Driving the replica](https://docs.rs/quepaxa/latest/quepaxa/guide/driving/index.html) | The event loop, every action, persist-before-send, timers, threads |
| [Durability and restart](https://docs.rs/quepaxa/latest/quepaxa/guide/durability/index.html) | What storage must promise, recovery, what breaks safety |
| [Snapshots](https://docs.rs/quepaxa/latest/quepaxa/guide/snapshots/index.html) | Compacting the log, installing a peer's snapshot |
| [Linearizable reads](https://docs.rs/quepaxa/latest/quepaxa/guide/reads/index.html) | Quorum reads on any replica, without a log slot |
| [Membership and leaders](https://docs.rs/quepaxa/latest/quepaxa/guide/membership/index.html) | Adding and removing members, choosing the leader order |
| [Tuning](https://docs.rs/quepaxa/latest/quepaxa/guide/tuning/index.html) | Every `Config` field, WAN settings, metrics |
| [Operating a cluster](https://docs.rs/quepaxa/latest/quepaxa/guide/operations/index.html) | Terms, LAN/WAN timers, membership, observers, metrics |
| [How the protocol works](https://docs.rs/quepaxa/latest/quepaxa/guide/protocol/index.html) | QuePaxa in a few pages, and a glossary |

### Multi-group guide (`quepaxa-multi`)

Multi-group API reference on [docs.rs/quepaxa-multi](https://docs.rs/quepaxa-multi) and guide chapters in [`crates/quepaxa-multi/docs`](https://github.com/dyxushuai/quepaxa/tree/main/crates/quepaxa-multi/docs):

| Chapter | What it covers |
|---|---|
| [Driving MultiShard](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa-multi/docs/driving.md) | Single-owner event loop, `cluster_id[0..8]` routing, `PersistBatch`, `UnknownGroupMessage` |
| [Snapshots and compaction](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa-multi/docs/snapshots.md) | `SnapshotBudget` throttling, straggler compaction, window rebalancing |
| [Group lifecycle](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa-multi/docs/lifecycle.md) | Online split and three-phase merge drains without zombie resurrection |

### Specifications, architecture, and project references

| Document | What it covers |
|---|---|
| [Paper tradeoffs](https://github.com/dyxushuai/quepaxa/blob/main/docs/paper-tradeoffs.md) | Design tradeoffs, deviations, and boundaries against the SOSP'23 paper |
| [Binary formats](https://github.com/dyxushuai/quepaxa/blob/main/docs/formats.md) | Wire v5, Durable v4, CoreState v7, C ABI 1.2, and QWAL v1 specifications |
| [Durability runbook](https://github.com/dyxushuai/quepaxa/blob/main/docs/durability.md) | Bootstrap vs. restart, Scheme A FIFO persist acks, QWAL GC, and format policy |
| [Operations runbook](https://github.com/dyxushuai/quepaxa/blob/main/docs/operations.md) | Multi-group topology, runtime security checklist, and verification profiles |
| [ADR 0002: Persist-before-send](https://github.com/dyxushuai/quepaxa/blob/main/docs/adr/0002-persist-before-send.md) | Structural durability gating contract (`Gate` and `Action::Persist`) |
| [Transport and storage](https://github.com/dyxushuai/quepaxa/blob/main/docs/transport.md) | Reference `examples/kv-tokio` TCP/mTLS/QUIC wire and vectored WAL design |
| [Benchmarks](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md) | LAN/WAN throughput, latency, degraded-leader, and etcd/OpenRaft comparisons |
| [Unsafe & FFI audit](https://github.com/dyxushuai/quepaxa/blob/main/docs/reviews/ffi-unsafe-audit.md) | Workspace `unsafe` inventory and C ABI safety audit |
| [Verification suite](https://github.com/dyxushuai/quepaxa/blob/main/verification/README.md) | TLA+/TLAPS specs, Verus and Kani proofs, bug canaries, and mutation baselines |
| [Glossary](https://github.com/dyxushuai/quepaxa/blob/main/GLOSSARY.md) | Canonical QuePaxa terminology and banned Raft-family API terms |
| [Security](https://github.com/dyxushuai/quepaxa/blob/main/SECURITY.md) | Threat model, durability/crypto boundaries, and vulnerability reporting |
| [Contributing](https://github.com/dyxushuai/quepaxa/blob/main/CONTRIBUTING.md) | Local setup, `./scripts/check.sh` lanes, and PR/canary workflow |
| [Changelog](https://github.com/dyxushuai/quepaxa/blob/main/CHANGELOG.md) | Release history and format/ABI compatibility notes |

## Examples

| Example | Shows |
|---|---|
| `cargo run -p quepaxa --example cluster` | Three replicas, writes and a linearizable read |
| `cargo run -p quepaxa --example restart` | Crash recovery, compaction, catching up from a snapshot |
| `cargo run -p quepaxa --example membership` | Replacing a member and the leader |
| [`examples/kv-tokio`](https://github.com/dyxushuai/quepaxa/tree/main/examples/kv-tokio) | A networked key-value store: TCP/mTLS and QUIC ([transport reference](https://github.com/dyxushuai/quepaxa/blob/main/docs/transport.md)), vectored fsync'd storage, snapshots, membership changes, a load generator |
| [`crates/quepaxa-ffi/examples/smoke.c`](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa-ffi/examples/smoke.c) | The same loop in C |

The first three share a small in-memory driver,
[`crates/quepaxa/examples/common`](https://github.com/dyxushuai/quepaxa/tree/main/crates/quepaxa/examples/common), written to be read.

## Guarantees and verification

- **Agreement and validity.** Every replica applies the same entries in the same order,
  only entries that were proposed, and each entry at most once.
- **Crash recovery.** Replies never leave before the state they report is durable, so a
  restarted replica never contradicts what it said before.
- **Linearizable reads.** Any replica serves linearizable reads in one quorum round, with
  no log slot and no disk write.
- **Membership changes.** Reconfigurations commit through the log (`Replica::propose_reconfiguration`)
  and take effect 64 slots after they are decided. `Config::leader_order` places the leader
  where a majority is closest.

Safety and liveness are checked by unit and property tests, a deterministic simulator
(packet loss, duplication, reordering, partitions, crash-restart with lost and torn writes,
snapshots, and membership changes) with agreement and linearizability oracles, delay-bounded
model checking of the real `Replica`, Kani and Verus deductive proofs, an independent TLA+
model with a TLAPS proof and Rust trace validation, fuzzing, Miri, mutation testing against
a tracked baseline, and seeded-bug canaries that must keep failing.

## Performance

In `examples/kv-tokio` with three replicas on one VM over loopback (`fsync`ed virtual disk,
50% writes and 50% linearizable reads), throughput reaches 250,000 operations/s at p50
7.2 ms and p99 14 ms. At 5,000 operations/s, p50 is 5.9 ms because latency tracks a few
`fsync` calls rather than offered load. See
[docs/benchmarks.md](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md) for
in-memory, multi-shard `io_uring` WAL, and simulated WAN results, and
[docs/benchmarks.md#against-etcd](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md#against-etcd)
for etcd v3.7.2 fault comparisons.

### QuePaxa vs OpenRaft (`0.10.1`)

Compared through the same etcd v3 KV gRPC API with `fsync`ed WALs on host `ext4` (`quepaxa` / `quepaxa-auto` vs [`openraft-kv`](https://github.com/dyxushuai/quepaxa/tree/main/examples/kv-tokio/bench/openraft) with Pre-Vote, pipelined `StreamAppend`, and binary framing). Full matrices and ranges: [LAN & WAN matrix](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md#against-openraft-lan-and-wan-156) and [2026-12-16 LAN check](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md#against-openraft-2026-12-16-native-lan-check).

| Dimension | QuePaxa (`1.0.0-rc.2`) | OpenRaft (`0.10.1`) |
|---|---|---|
| Failover | No lease or elections; quorum hedging | Leader lease (`election_timeout_max`) + elections |
| Write path | Adaptive slot pipeline; indirect `Data` above 1 KiB | Single-leader `StreamAppend`; inline log values |
| Linearizable reads | Any replica, 1 quorum round, clock-free | Leader `ReadIndex` / `LeaseRead` |
| Runtime and FFI | Sans-IO `#![no_std]` (`bytes` only), C ABI 1.2 | `std` async (`AsyncRuntime`, Tokio default) |
| Multi-group | Built-in `quepaxa-multi` (0 idle wakeups, shared WAL) | Single group per `Raft` instance |
| Verification | TLAPS, Verus, Kani, model checker, DST | Integration and sim tests, production ecosystem |

| Scenario (interleaved medians) | QuePaxa | OpenRaft `0.10.1` | Cause |
|---|---|---|---|
| LAN `PUT` 50k/s, 17 B (5×) | **6.3 / 12.6 ms** p50/p99, **0 err** | 1,813 / 2,896 ms, 0–21.7k err | Adaptive pipeline vs leader queue |
| LAN Leader `SIGKILL`, 5k/s (5×) | **0 err**, **53 ms** gap | 2,417 err, 519 ms gap | No election or leader lease |
| LAN Leader `SIGSTOP` 200 ms × 4 (5×) | **22.7 ms** p99, **50 ms** gap | 201.9 ms p99, 215 ms gap | Hedging bypasses stalled leader |
| LAN `Mixed` 20k/s, 90% GET (5×) | 6.8 / 18.2 ms p50/p99 | **2.9 / 12.9 ms** p50/p99 | OpenRaft leader heartbeat reads |
| WAN 5-region `crash` / `partition` (3×) | **0 err**, **746–778 ms** gap | 2,731–3,336 err, 3.4–5.5 s gap | Deterministic rotation, no lease |
| WAN 5-region 50k/s, 17 B (3×) | **49.9k/s**, **247 ms** p50, **0 err** | 49.9k/s, 3,169 ms p50, 1,967 err | Batch pipeline vs leader queue |
| WAN 5-region 10k/s, 4 KiB (3×) | 9.4k/s, 16,386 err | **10.0k/s**, **386 ms** p50, **0 err** | Inline log vs indirect `Data` fetch |
| WAN 5-region adversary, 30k/s (3×) | **30.0k/s**, **605 ms** p50, **0 err** | 22.5k/s, 3,636 ms p50, 453.4k err | Hedging bypasses moving delays |

Single 16-vCPU VM with emulated WAN links (host load `3.8–19.1` during native LAN runs; 5-round ranges did not overlap on `50k/s`, `SIGKILL`, or `SIGSTOP`). Directional single-host comparison, not a multi-host SLA.

## Platforms

QuePaxa is tested natively on Linux, macOS, and Windows (`x86_64` and `aarch64`). The C ABI
is tested on Android (emulator) and iOS (simulator). The core crate builds for
`wasm32-unknown-unknown` and `thumbv7em-none-eabihf` (`no_std` with `alloc`). The minimum
supported Rust version (MSRV) is 1.89.

## Status

`1.0.0-rc.2` (1.0 release candidate). Wire v5, Durable v4, CoreState v7, QWAL v1, and C ABI
1.2 are frozen for 1.0. Additive, backwards-compatible changes bump minor versions, and the
[changelog](https://github.com/dyxushuai/quepaxa/blob/main/CHANGELOG.md) records every
release. Byzantine faults and vote-only witnesses are not supported.

## Architecture

QuePaxa separates timing-free consensus safety (`crates/quepaxa`, `crates/quepaxa-multi`)
from caller-owned networking, timers, and durability (`crates/quepaxa-ffi`,
`examples/kv-tokio`). Safety state never reads clocks or performs I/O, `Action::Persist`
gates outgoing `then` frames until records are durable, and callers drain `poll_actions`
before the next mutating call.

```mermaid
flowchart LR
  Host["Host runtime (examples/kv-tokio or C FFI caller)"] -->|"propose / handle / handle_timeout"| Core["Sans-IO consensus core (crates/quepaxa, crates/quepaxa-multi)"]
  Core -->|"poll_actions: Persist(id, records, then)"| WAL["Durable storage (records.log / QWAL / snapshot.bin)"]
  WAL -->|"Input::Persisted(id) then release then[]"| Net["Peer transport (Wire v5 over TCP/mTLS or QUIC)"]
  Core -->|"poll_actions: Send / Commit / ReadReady"| Host
  Sim["Deterministic sim & model checker (crates/quepaxa-sim)"] -.->|"faults & G1-G6/linearizability oracles"| Core
  Formal["TLA+/TLAPS, Verus & Kani proofs (verification)"] -.->|"machine-checked safety & traces"| Core
```

| Directory | Contract | Role |
|---|---|---|
| `crates` | [crates/README.md](https://github.com/dyxushuai/quepaxa/blob/main/crates/README.md) | Core `#![no_std]` consensus (`quepaxa`), multi-group coordinator (`quepaxa-multi`), C ABI 1.2 (`quepaxa-ffi`), and deterministic simulator (`quepaxa-sim`). |
| `examples` | [examples/README.md](https://github.com/dyxushuai/quepaxa/blob/main/examples/README.md) | Reference `kv-tokio` runtime with TCP/mTLS/QUIC transport, group-commit `fsync` and `io_uring` WAL, etcd v3 KV gRPC API, and LAN/WAN benchmarks. |
| `scripts` | [scripts/README.md](https://github.com/dyxushuai/quepaxa/blob/main/scripts/README.md) | Local fast-lane gate (`check.sh`), release automation, and exclusive lock wrapper (`heavy`). |
| `verification` | [verification/README.md](https://github.com/dyxushuai/quepaxa/blob/main/verification/README.md) | TLA+/TLAPS specs and traces, Verus proofs, working-tree bug canaries, and `cargo-mutants` baselines. |

Run the local verification suite from the repository root:

```sh
cargo test --workspace --exclude quepaxa-sim
./scripts/check.sh
```

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/dyxushuai/quepaxa/blob/main/LICENSE-APACHE) or
[MIT license](https://github.com/dyxushuai/quepaxa/blob/main/LICENSE-MIT) at your option.
