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

Both `kv-tokio` (`quepaxa` and `quepaxa-auto`) and
[`openraft-kv`](https://github.com/dyxushuai/quepaxa/tree/main/examples/kv-tokio/bench/openraft)
(`openraft 0.10.1` with Pre-Vote, pipelined `StreamAppend`, and binary framing) are driven
through the same etcd v3 KV gRPC API with `fsync`ed WALs on host `ext4` on one 16-vCPU VM
using interleaved runs. Read the full tables, disk regimes, and methodology in
[docs/benchmarks.md#against-openraft-lan-and-wan-156](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md#against-openraft-lan-and-wan-156)
and the
[2026-12-16 LAN check](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md#against-openraft-2026-12-16-native-lan-check).

**Architecture and feature comparison**

| Dimension | QuePaxa (`1.0.0-rc.2`) | OpenRaft (`0.10.1`) | Benchmark impact |
|---|---|---|---|
| **Protocol and failover** | Multi-leader round-robin QuePaxa (SOSP'23). No leader lease or election pause. Quorum hedging bypasses slow leaders. | Leader-based Raft (Pre-Vote and `StreamAppend`). Leader lease (`election_timeout_max`) and elections on leader loss. | QuePaxa keeps **0 errors** on `SIGKILL` (`53 ms` vs `519 ms` gap), hedges past `200 ms` pauses in `50 ms`, and avoids WAN adversary collapse. |
| **Write path and batching** | Adaptive slot pipeline (`quepaxa-auto`) with write batching across quorum rounds. | Single-leader replication stream with follower forwarding queue. | QuePaxa holds `6.28 / 12.61 ms` at `50k/s` LAN (`230×` lower p99) and `50k/s` 0-error WAN. OpenRaft has lower p50 on calm low-rate WAN (`365` vs `408 ms`). |
| **Large payloads** | Content-addressable indirect `Data` fetch above `--inline-batch-bytes` (1 KiB). | Inline log entries streamed over `StreamAppend`. | OpenRaft leads high-rate `4 KiB` WAN (`0` vs `16.4k` errors) and `5k/s` 4 KiB LAN (`7.09` vs `8.90 ms`). |
| **Linearizable reads** | Any replica in 1 quorum round (`ReadReady`), with no log slot, disk write, or clock dependency. | Leader `ensure_linearizable` (`ReadPolicy::ReadIndex` or `LeaseRead`). | OpenRaft leads `20k/s` 90%-read LAN mixed (`2.90` vs `6.80 ms` p50) via heartbeat quorums. |
| **Execution and targets** | Sans-IO `#![no_std]` + `alloc` (`bytes` only), caller-owned I/O and timers, frozen **C ABI 1.2** (`quepaxa-ffi`). | `std` async engine (`AsyncRuntime`, Tokio default). Engine owns tasks, timers, and replication. | QuePaxa embeds in `wasm32`, Cortex-M, C/C++, and custom runtimes. OpenRaft gives turnkey async Rust integration. |
| **Multi-group and membership** | Built-in `quepaxa-multi` (Split and Merge, **0 idle wakeups** across 1,024 groups, shared WAL). Log-ordered reconfig (+64 slots), observers, and auto WAN placement. | Single group per `Raft` instance (multi-Raft left to host). Joint consensus (`change_membership`), learners, and leader transfer. | QuePaxa scales idle and active groups on one shared WAL without heartbeat storms. |
| **Verification** | TLA+/TLAPS proof, Verus and Kani proofs, delay-bounded model checker, DST, and mutation baseline. | Extensive Rust integration and simulation tests with a mature production ecosystem (Databend and others). | Machine-checked safety (`FR1` to `FR4`) independent of clocks or timing. |

**3-node LAN (5× interleaved native, `ext4` `fsync`, 16 conns, `0bac929`)**

| Workload | `quepaxa-auto` (median, range) | `openraft 0.10.1` (median, range) |
|---|---|---|
| `PUT` 5,000/s (17 B) | 7.33 / 18.78 ms p50/p99, 0 err | **6.93 / 16.86 ms** p50/p99, 0 err |
| `PUT` 30,000/s (17 B) | **10.11 / 24.71 ms** p50/p99, 0 err | 11.83 / 102.87 ms p50/p99, 0 err |
| `PUT` 50,000/s (17 B) | **6.28 / 12.61 ms** (p99 9.7–24.9), **0 err** | 1,813 / 2,896 ms (p99 303–4,443), 0–21.7k err |
| `Mixed` 20,000/s (90% lin. GET) | 6.80 / 18.18 ms p50/p99, 0 err | **2.90 / 12.90 ms** p50/p99, 0 err |
| `PUT` 5,000/s (4 KiB) | 8.90 / 21.07 ms p50/p99, 0 err | **7.09 / 14.81 ms** p50/p99, 0 err |
| Leader `SIGKILL` (5k/s on followers) | **0 err**, **53 ms** gap (27–85), 0 ms deg | 2,417 err (2.3k–2.7k), 519 ms gap (484–552) |
| Leader `SIGSTOP` 200 ms × 4 (5k/s) | **0 err**, **22.7 ms** p99, **50 ms** gap (28–149) | 0 err, 201.9 ms p99, 215 ms gap (208–344) |

**Peak LAN, leader faults, and 5-region emulated WAN (3× interleaved, host `ext4` `fsync`)**

| Scenario | QuePaxa (`quepaxa` / `quepaxa-auto`) | OpenRaft `0.10.1` (`openraft` / `-tuned`) |
|---|---|---|
| LAN peak closed-loop (256 clients) | **44,728/s** PUT, **146,532/s** lin. GET | 26,732/s PUT, 112,601/s lin. GET |
| LAN 3-node `far-leader` +50 ms (5k/s) | **0 errors**, **115 ms** gap (`quepaxa`) | 0 err / 301 ms (tuned: 73,081 err / 14.3 s) |
| 5-region WAN `calm` (`ap-ne`, 1k/s) | 407.9 ms p50, 0 errors (`quepaxa`) | **365.4 ms** p50, 0 errors (`openraft`) |
| 5-region WAN `crash` / `partition` (1k/s) | **0 errors**, **746–778 ms** gap (`quepaxa`) | 2,731–3,336 errors, 3.4–5.5 s gap |
| 5-region WAN 17 B open-loop (50k/s) | **49,948/s**, **247 / 681 ms**, **0 errors** | 49,915/s, 3,169 / 6,549 ms, 1,967 errors |
| 5-region WAN 4 KiB open-loop (10k/s) | 9,442/s, 308 / 6,503 ms, 16,386 errors | **9,989/s**, **386 / 1,105 ms**, **0 errors** |
| 5-region WAN dynamic adversary (30k/s) | **29,972/s**, **605 ms** p50, **0 errors** | 22,453/s, 3,636 ms p50, 453.4k errors |

- **Where QuePaxa leads.** High-rate small writes (`230×` lower median p99 at 50k/s LAN with `0` errors, and 50k/s with `0` errors across 5 WAN regions), closed-loop peak throughput (`+67%` PUT), zero-error failover on leader `SIGKILL` (`53 ms` vs `519 ms` gap and `0` vs `2,417` errors), and gray-failure resilience (routing around `200 ms` leader pauses in `50 ms`, `8.9×` lower p99).
- **Where OpenRaft leads.** 90%-read LAN mixed latency (`2.90` vs `6.80 ms` p50 via lightweight linearizable heartbeats), steady calm WAN p50 (`365` vs `408 ms`), and high-rate 4 KiB WAN writes (inline log values vs QuePaxa's content-addressable indirect `Data` path).
- **Caveat.** All numbers come from one shared 16-vCPU VM with emulated WAN links (host load ranged from `3.8` to `19.1` during native LAN runs). On `50k/s`, `SIGKILL`, and `SIGSTOP`, the 5-round ranges did not overlap, yet single-host measurements are directional comparisons rather than multi-host production SLAs.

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
