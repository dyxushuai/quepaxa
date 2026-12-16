# quepaxa

[![crates.io](https://img.shields.io/crates/v/quepaxa.svg)](https://crates.io/crates/quepaxa)
[![docs.rs](https://img.shields.io/docsrs/quepaxa)](https://docs.rs/quepaxa)
[![CI](https://github.com/dyxushuai/quepaxa/actions/workflows/ci.yml/badge.svg)](https://github.com/dyxushuai/quepaxa/actions/workflows/ci.yml)
[![MSRV](https://img.shields.io/crates/msrv/quepaxa)](#status-and-platforms)
[![no_std](https://img.shields.io/badge/no__std-alloc-blue)](#status-and-platforms)
[![license](https://img.shields.io/crates/l/quepaxa.svg)](#license)

Fast, low-latency Rust implementation of
[QuePaxa](https://bford.info/pub/os/quepaxa/quepaxa.pdf) (SOSP'23), a high-throughput
consensus engine for replicated state machines that commits in one round trip and never
stalls on election timeouts. A leader drives a 1-RTT fast path with adaptive slot
pipelining, and hedged proposers keep the log moving when the leader is slow, partitioned,
or dead. QuePaxa is the protocol behind Cloudflare Research's
[Meerkat](https://blog.cloudflare.com/meerkat-introduction/) global consensus service
([why they chose QuePaxa](https://blog.cloudflare.com/choosing-quepaxa/)).

- **Low latency and high throughput.** Sustains `50k PUT/s` at `6.3 ms` p50 and `12.6 ms`
  p99 on a 3-node `fsync`ed `ext4` LAN cluster with `0` errors (`1,813 ms` p50 and
  `2,896 ms` p99 on OpenRaft `0.10.1`). Core propose-to-commit takes `5.1 µs` (`332 ns`
  pipelined), CPU-bound tmpfs hits `99.8k ops/s` at `0.58 ms` p50, and 32-group `io_uring`
  WAL coalescing reaches `165k–169k commits/s` ([benchmarks](#performance-and-benchmarks)).
- **Fast failover without elections or leader leases.** Survives a LAN leader `SIGKILL` at
  `5k PUT/s` with `0` errors and a `53 ms` median gap (`519 ms` and `2,417` errors on
  OpenRaft), and hedges around `200 ms` `SIGSTOP` pauses at `22.7 ms` p99.
- **Sans-IO and `no_std`.** Core safety depends only on `bytes` and touches no network,
  disk, or clock. Drive it from Tokio, OS threads, an event loop, or a simulator.
- **Multi-group and C ABI ready.** Includes `quepaxa-multi` (`0` idle wakeups and `0.001%`
  CPU across `1,024` groups) and a frozen C ABI (`1.2`) with prebuilt libraries for desktop
  and mobile.
- **Continuously verified.** Backed by TLAPS, Verus, and Kani proofs, deterministic
  simulation, delay-bounded model checking, fuzzing, Miri, and mutation baselines
  ([details](#guarantees-and-verification)).

## Install

```sh
cargo add quepaxa bytes
# For multi-group coordination:
cargo add quepaxa-multi quepaxa bytes
```

On `no_std` targets, pass `--no-default-features` for `bytes`. For C, C++, Go, or Swift,
download prebuilt libraries from
[GitHub Releases](https://github.com/dyxushuai/quepaxa/releases) and see
[docs.rs/quepaxa-ffi](https://docs.rs/quepaxa-ffi).

## Quick start

A single-member cluster commits locally. With multiple members, send `Action::Send` frames
(and each `Action::Persist`'s `then` frames after records are durable) to peers and pass
incoming frames back through `Replica::handle`.

```rust
use std::collections::VecDeque;

use bytes::Bytes;
use quepaxa::{Action, Config, Frame, Input, NodeId, Replica, Timestamp};

fn main() -> Result<(), quepaxa::Error> {
    // Cluster id, replica id, members, and a fresh OS CSPRNG seed per start.
    let cfg = Config::new([7; 16], NodeId(0), vec![NodeId(0)], [42; 32]);
    // Use Replica::bootstrap on empty storage and Replica::new on restarts.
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
            // Append and fsync records, send `then`, then report Input::Persisted(id).
            Action::Persist { id, records, then, .. } => {
                disk.extend(records.into_iter().map(Frame::into_bytes));
                assert!(then.is_empty());
                replica.handle(Timestamp(0), Input::Persisted(id))?;
                replica.poll_actions(&mut buf);
                queue.extend(buf.drain(..));
            }
            Action::Send(_out) => { /* deliver out.frame to out.to */ }
            Action::Commit { entries, .. } => {
                committed.extend(entries.into_iter().map(|e| e.payload));
            }
            _ => {}
        }
    }
    assert_eq!(committed, [Bytes::from_static(b"set x 1")]);
    Ok(())
}
```

Next, read the three-replica example in
[`crates/quepaxa/examples/cluster.rs`](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa/examples/cluster.rs)
and the [API guide](https://docs.rs/quepaxa/latest/quepaxa/guide/index.html).

## Performance and benchmarks

In Raft and Multi-Paxos, one leader drives progress. A crashed leader blocks writes for an
election timeout, and a slow leader that still answers heartbeats degrades every write.
QuePaxa combines a 1-RTT leader fast path and adaptive slot pipelining with quorum hedging
on stalled slots. The protocol trades extra messages on slow rounds for lower tail latency,
higher write throughput, and uninterrupted failover.

### QuePaxa vs OpenRaft (`0.10.1`)

Both `kv-tokio` (`quepaxa` / `quepaxa-auto`) and
[`openraft-kv`](https://github.com/dyxushuai/quepaxa/tree/main/examples/kv-tokio/bench/openraft)
(Pre-Vote, pipelined `StreamAppend`, binary framing) serve the same etcd v3 KV gRPC API
with `fsync`ed WALs on host `ext4`. See
[docs/benchmarks.md](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md)
for full tables, multi-shard `io_uring` WAL scaling (`165k–169k commits/s`), and
[etcd v3.7.2 comparisons](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md#against-etcd).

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

Measured on one 16-vCPU VM with emulated WAN links (host load `3.8–19.1` during native LAN
runs; 5-round ranges did not overlap on `50k/s`, `SIGKILL`, or `SIGSTOP`). Full ranges and
disk regimes live in
[LAN and WAN matrix](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md#against-openraft-lan-and-wan-156)
and [2026-12-16 LAN check](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md#against-openraft-2026-12-16-native-lan-check).

## Architecture

QuePaxa splits timing-free consensus safety (`crates/quepaxa`, `crates/quepaxa-multi`) from
caller-owned networking, timers, and storage (`crates/quepaxa-ffi`, `examples/kv-tokio`).
`Action::Persist` gates outgoing `then` frames until records are durable, and callers drain
`poll_actions` before the next mutating call.

```mermaid
flowchart LR
  Host["Host runtime (kv-tokio or C FFI)"] -->|"propose / handle / handle_timeout"| Core["Sans-IO core (quepaxa, quepaxa-multi)"]
  Core -->|"Persist(id, records, then)"| WAL["Durable WAL & snapshots"]
  WAL -->|"Persisted(id), then release then[]"| Net["Peer transport (Wire v5 TCP/mTLS or QUIC)"]
  Core -->|"Send / Commit / ReadReady"| Host
  Sim["Deterministic sim & model checker"] -.->|"faults & G1-G6 oracles"| Core
  Formal["TLA+/TLAPS, Verus & Kani"] -.->|"machine-checked safety"| Core
```

| Directory | Role |
|---|---|
| [`crates`](https://github.com/dyxushuai/quepaxa/blob/main/crates/README.md) | Core `#![no_std]` consensus (`quepaxa`), multi-group scheduler (`quepaxa-multi`), C ABI 1.2 (`quepaxa-ffi`), and simulator (`quepaxa-sim`) |
| [`examples`](https://github.com/dyxushuai/quepaxa/blob/main/examples/README.md) | Reference `kv-tokio` store with TCP/mTLS/QUIC transport, `fsync` / `io_uring` WAL, etcd v3 gRPC API, and LAN/WAN benchmarks |
| [`verification`](https://github.com/dyxushuai/quepaxa/blob/main/verification/README.md) | TLA+/TLAPS specs and traces, Verus proofs, seeded-bug canaries, and `cargo-mutants` baselines |
| [`scripts`](https://github.com/dyxushuai/quepaxa/blob/main/scripts/README.md) | Local fast-lane gate (`check.sh`), release automation, and exclusive lock wrapper (`heavy`) |

## Guarantees and verification

- **Agreement and validity.** Every replica applies the same proposed entries in the same
  order, each at most once.
- **Crash recovery.** Replies never leave before their state is durable, so a restarted
  replica never contradicts prior output.
- **Linearizable reads.** Any replica serves linearizable reads in one quorum round with no
  log slot or disk write.
- **Reconfiguration.** Membership changes commit through the log (`Replica::propose_reconfiguration`)
  and take effect 64 slots later. `Config::leader_order` places the leader near a majority.

Verified by unit and property tests, deterministic simulation (packet loss, partitions,
crash-restart with torn writes, snapshots, and reconfigurations), delay-bounded model
checking of `Replica`, Kani and Verus proofs, a TLA+/TLAPS proof with Rust trace
validation, fuzzing, Miri, mutation baselines, and seeded-bug canaries.

```sh
./scripts/check.sh
```

## Examples

| Example | What it shows |
|---|---|
| `cargo run -p quepaxa --example cluster` | Three replicas, writes, and a linearizable read |
| `cargo run -p quepaxa --example restart` | Crash recovery, compaction, and snapshot catch-up |
| `cargo run -p quepaxa --example membership` | Member replacement and leader rotation |
| [`examples/kv-tokio`](https://github.com/dyxushuai/quepaxa/tree/main/examples/kv-tokio) | Networked KV store over TCP/mTLS or QUIC with group-commit WAL and load generator |
| [`crates/quepaxa-ffi/examples/smoke.c`](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa-ffi/examples/smoke.c) | Driving the consensus loop from C |

## Documentation

- **Core guide ([docs.rs/quepaxa](https://docs.rs/quepaxa)).**
  [Driving](https://docs.rs/quepaxa/latest/quepaxa/guide/driving/index.html),
  [durability](https://docs.rs/quepaxa/latest/quepaxa/guide/durability/index.html),
  [snapshots](https://docs.rs/quepaxa/latest/quepaxa/guide/snapshots/index.html),
  [reads](https://docs.rs/quepaxa/latest/quepaxa/guide/reads/index.html),
  [membership](https://docs.rs/quepaxa/latest/quepaxa/guide/membership/index.html),
  [tuning](https://docs.rs/quepaxa/latest/quepaxa/guide/tuning/index.html),
  [operations](https://docs.rs/quepaxa/latest/quepaxa/guide/operations/index.html), and
  [protocol](https://docs.rs/quepaxa/latest/quepaxa/guide/protocol/index.html).
- **Multi-group guide ([docs.rs/quepaxa-multi](https://docs.rs/quepaxa-multi)).**
  [Driving MultiShard](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa-multi/docs/driving.md),
  [snapshots and compaction](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa-multi/docs/snapshots.md), and
  [group lifecycle](https://github.com/dyxushuai/quepaxa/blob/main/crates/quepaxa-multi/docs/lifecycle.md).
- **Specs and runbooks.**
  [Binary formats](https://github.com/dyxushuai/quepaxa/blob/main/docs/formats.md),
  [durability runbook](https://github.com/dyxushuai/quepaxa/blob/main/docs/durability.md),
  [operations runbook](https://github.com/dyxushuai/quepaxa/blob/main/docs/operations.md),
  [transport and storage](https://github.com/dyxushuai/quepaxa/blob/main/docs/transport.md),
  [paper tradeoffs](https://github.com/dyxushuai/quepaxa/blob/main/docs/paper-tradeoffs.md),
  [ADR 0002 persist-before-send](https://github.com/dyxushuai/quepaxa/blob/main/docs/adr/0002-persist-before-send.md),
  [benchmarks](https://github.com/dyxushuai/quepaxa/blob/main/docs/benchmarks.md), and
  [unsafe & FFI audit](https://github.com/dyxushuai/quepaxa/blob/main/docs/reviews/ffi-unsafe-audit.md).
- **Project.**
  [Glossary](https://github.com/dyxushuai/quepaxa/blob/main/GLOSSARY.md),
  [security](https://github.com/dyxushuai/quepaxa/blob/main/SECURITY.md),
  [contributing](https://github.com/dyxushuai/quepaxa/blob/main/CONTRIBUTING.md), and
  [changelog](https://github.com/dyxushuai/quepaxa/blob/main/CHANGELOG.md).

## Status and platforms

`1.0.0-rc.3` (1.0 release candidate). Wire v5, Durable v4, CoreState v7, QWAL v1, and C ABI
1.2 are frozen for 1.0, and backwards-compatible additions bump minor versions. Byzantine
faults and vote-only witnesses are not supported.

Tested on Linux, macOS, and Windows (`x86_64`, `aarch64`), with C ABI tests on Android and
iOS. The core builds for `wasm32-unknown-unknown` and `thumbv7em-none-eabihf` (`no_std`
with `alloc`). MSRV is Rust 1.89.

## License

Licensed under either of
[Apache License, Version 2.0](https://github.com/dyxushuai/quepaxa/blob/main/LICENSE-APACHE)
or [MIT license](https://github.com/dyxushuai/quepaxa/blob/main/LICENSE-MIT) at your option.
