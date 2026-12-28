# quepaxa

[![CI](https://github.com/dyxushuai/quepaxa/actions/workflows/ci.yml/badge.svg)](https://github.com/dyxushuai/quepaxa/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/crates/l/quepaxa.svg)](#license)
[![crates.io](https://img.shields.io/crates/v/quepaxa.svg)](https://crates.io/crates/quepaxa)
[![Rust 1.89+ | no_std](https://img.shields.io/badge/Rust%201.89%2B-no__std%20alloc-blue)](docs/architecture.md)

Fast, low-latency Rust implementation of
[QuePaxa](https://bford.info/pub/os/quepaxa/quepaxa.pdf) (SOSP'23), a high-throughput
consensus engine for replicated state machines that commits in one round trip and never
stalls on election timeouts. A leader drives a 1-RTT fast path with adaptive slot
pipelining, and hedged proposers keep the log moving when the leader is slow, partitioned,
or dead. QuePaxa is the protocol behind Cloudflare Research's
[Meerkat](https://blog.cloudflare.com/meerkat-introduction/) global consensus service
([why they chose QuePaxa](https://blog.cloudflare.com/choosing-quepaxa/)).
Browse the [landing page](https://dyxushuai.github.io/quepaxa/) or API docs at
[docs.rs/quepaxa](https://docs.rs/quepaxa).

```mermaid
flowchart LR
  Host["Host runtime (kv-tokio or C FFI)"] -->|"propose / handle / handle_timeout"| Core["Sans-IO core (quepaxa, quepaxa-multi)"]
  Core -->|"Persist(id, records, then)"| WAL["Durable WAL and snapshots"]
  WAL -->|"Persisted(id), release then[]"| Net["Wire v5 TCP/mTLS or QUIC"]
  Core -->|"Send / Commit / ReadReady"| Host
  Sim["Deterministic sim and model checker"] -.->|"faults and G1-G6 oracles"| Core
  Formal["TLA+/TLAPS and Verus"] -.->|"machine-checked safety"| Core
```

## Four surfaces

| Surface | Path | Scope | Purpose |
|---|---|---|---|
| `quepaxa` | [`crates/quepaxa`](crates/quepaxa/README.md) | `#![no_std]` (`alloc`), `bytes` only | Sans-IO 1-RTT consensus core (`Replica`, `Config`, `Action`, `Input`), Wire v5, Durable v4, CoreState v7. |
| `quepaxa-multi` | [`crates/quepaxa-multi`](crates/quepaxa-multi/README.md) | `#![no_std]` (`alloc`) | Single-owner `MultiShard` coordinator (`0` idle wakeups across `1,024` groups), shared WAL batching, online Split/Merge. |
| `quepaxa-ffi` | [`crates/quepaxa-ffi`](crates/quepaxa-ffi/README.md) | Frozen C ABI `2.0` (`quepaxa.h`) | Embeddable static/shared libraries for C, C++, Go, Swift, Android, and iOS. |
| `kv-tokio` | [`examples/kv-tokio`](examples/kv-tokio/README.md) | Reference runtime (`publish = false`) | Tokio KV store with TCP/mTLS/QUIC, `fsync` / `io_uring` WAL, line protocol, and etcd v3 gRPC front end. |

## Quickstart

In five steps you will install `quepaxa`, run a single-replica commit loop, test a
three-replica cluster, start a local networked KV cluster, and run the repository gate.

1. Add `quepaxa` (and optionally `quepaxa-multi`) to your Rust project:

```sh
cargo add quepaxa bytes
# For multi-group coordination:
cargo add quepaxa-multi quepaxa bytes
```

   On `no_std` targets, pass `--no-default-features` for `bytes`. For C, C++, Go, or Swift,
   download prebuilt libraries from
   [GitHub Releases](https://github.com/dyxushuai/quepaxa/releases) and see
   [docs.rs/quepaxa-ffi](https://docs.rs/quepaxa-ffi). Run `cargo check` to confirm the
   dependency resolves cleanly.

2. Drive a minimal single-replica propose, persist, and commit loop. With multiple members,
   send `Action::Send` frames (and each `Action::Persist`'s `then` frames after records are
   durable) to peers and feed incoming frames back through `Replica::handle`.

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

   Expected output: compiles and exits with status `0` after asserting
   `committed == [b"set x 1"]`.

3. Run the three-replica in-memory examples:

```sh
cargo run -p quepaxa --example cluster
cargo run -p quepaxa --example restart
cargo run -p quepaxa --example membership
```

   Expected output: `cluster` prints identical applied logs for replicas 0-2, a linearizable
   read barrier slot (`replica 1 may serve reads of state through slot ...`), and fast-path
   counters. `restart` prints recovery and snapshot catch-up logs. `membership` prints
   `epoch 1 starts at slot ...` and `replica 0 retired from epoch 1`.

4. Launch a local 3-node networked KV cluster with `fsync`ed WALs:

```sh
examples/kv-tokio/run-local.sh 5000 5
```

   Expected output: drives 5 seconds at 5,000 ops/s across three `kv-tokio` replicas and
   prints throughput, p50/p90/p99 latency, and `0` errors.

5. Run the local verification gate:

```sh
./scripts/check.sh
```

   Expected output: exits with status `0` after passing `rustfmt`, `clippy`, `rustdoc`,
   `nextest`, doctests, `thumbv7em-none-eabihf` `no_std` builds, and `cargo-deny`.

## Benchmarks

Single-host 16-vCPU VM results with `fsync`ed host `ext4` disks and emulated WAN links (not
multi-host production SLAs). See [docs/comparison.md](docs/comparison.md) and
[docs/benchmarks.md](docs/benchmarks.md) for full tables and reproduction commands.

| Scenario (interleaved medians) | QuePaxa | OpenRaft `0.10.1` | Primary reason |
|---|---|---|---|
| LAN `PUT` 50k/s, 17 B (5x) | **6.3 / 12.6 ms** p50/p99, **0 err** | 1,813 / 2,896 ms, 0-21.7k err | Adaptive pipeline vs. leader queue |
| LAN Leader `SIGKILL`, 5k/s (5x) | **0 err**, **53 ms** gap | 2,417 err, 519 ms gap | No election or leader lease |
| LAN Leader `SIGSTOP` 200 ms x 4 (5x) | **22.7 ms** p99, **50 ms** gap | 201.9 ms p99, 215 ms gap | Hedging bypasses stalled leader |
| LAN `Mixed` 20k/s, 90% GET (5x) | 6.8 / 18.2 ms p50/p99 | **2.9 / 12.9 ms** p50/p99 | OpenRaft leader heartbeat reads |
| WAN 5-region `crash` / `partition` (3x) | **0 err**, **746-778 ms** gap | 2,731-3,336 err, 3.4-5.5 s gap | Deterministic rotation, no lease |
| WAN 5-region 50k/s, 17 B (3x) | **49.9k/s**, **247 ms** p50, **0 err** | 49.9k/s, 3,169 ms p50, 1,967 err | Batch pipeline vs. leader queue |
| WAN 5-region 10k/s, 4 KiB (3x) | 9.4k/s, 16,386 err | **10.0k/s**, **386 ms** p50, **0 err** | Inline log vs. indirect `Data` fetch |
| WAN 5-region adversary, 30k/s (3x) | **30.0k/s**, **605 ms** p50, **0 err** | 22.5k/s, 3,636 ms p50, 453.4k err | Hedging bypasses moving delays |

Core propose-to-commit takes `5.1 us` (`332 ns` pipelined). CPU-bound tmpfs hits
`99.8k ops/s` at `0.58 ms` p50, and single-node 32-group `io_uring` WAL coalescing reaches
`165k-169k commits/s`.

## How quepaxa compares

| Dimension | QuePaxa (`1.0.0-rc.3`) | OpenRaft (`0.10.1`) | etcd (`v3.7.2`) |
|---|---|---|---|
| Failover | No lease or elections; quorum hedging | Leader lease + elections | Election timeout + campaign |
| Linearizable reads | Any replica, 1 quorum round, clock-free | Leader `ReadIndex` / `LeaseRead` | Quorum read via leader |
| Runtime and FFI | Sans-IO `#![no_std]` (`bytes` only), C ABI 2.0 | `std` async (Tokio default) | Complete Go server daemon |
| Multi-group | Built-in `quepaxa-multi` (`0` idle wakeups) | Single group per instance | Single Raft group |
| Verification | TLAPS, Verus, model checker, DST | Integration and sim tests | Production ecosystem |

Read the full comparison and **when not to use quepaxa** in
[docs/comparison.md](docs/comparison.md).

## Documentation and AI context

- **AI context and site:** [llms.txt](llms.txt), [llms-full.txt](llms-full.txt),
  [landing page](https://dyxushuai.github.io/quepaxa/), and
  [docs.rs/quepaxa](https://docs.rs/quepaxa).
- **Diataxis guides:** [Architecture](docs/architecture.md),
  [CLI and API reference](docs/cli-and-api.md),
  [Comparison and limits](docs/comparison.md),
  [FAQ](docs/faq.md),
  [Operations runbook](docs/operations.md), and
  [Durability runbook](docs/durability.md).
- **Specs and benchmarks:** [Binary formats](docs/formats.md),
  [Transport and TLS](docs/transport.md),
  [Paper tradeoffs](docs/paper-tradeoffs.md),
  [ADR 0002 persist-before-send](docs/adr/0002-persist-before-send.md),
  [Benchmarks archive](docs/benchmarks.md), and
  [Unsafe and FFI audit](docs/reviews/ffi-unsafe-audit.md).
- **Crate guides:** [Core driving](crates/quepaxa/docs/driving.md),
  [durability](crates/quepaxa/docs/durability.md),
  [snapshots](crates/quepaxa/docs/snapshots.md),
  [reads](crates/quepaxa/docs/reads.md),
  [membership](crates/quepaxa/docs/membership.md),
  [tuning](crates/quepaxa/docs/tuning.md),
  [protocol](crates/quepaxa/docs/protocol.md),
  [MultiShard driving](crates/quepaxa-multi/docs/driving.md),
  [MultiShard snapshots](crates/quepaxa-multi/docs/snapshots.md), and
  [group lifecycle](crates/quepaxa-multi/docs/lifecycle.md).
- **Project metadata:** [Glossary](GLOSSARY.md), [Verification](verification/README.md),
  [Security](SECURITY.md), [Contributing](CONTRIBUTING.md), [Changelog](CHANGELOG.md),
  [CITATION.cff](CITATION.cff), and [codemeta.json](codemeta.json).

## Status and platforms

`1.0.0-rc.3` (1.0 release candidate). Wire v5, Durable v4, CoreState v7, QWAL v1, and C ABI
2.0 are frozen for 1.0, and backwards-compatible additions bump minor versions. Byzantine
faults and vote-only witnesses are not supported.

Tested on Linux, macOS, and Windows (`x86_64`, `aarch64`), with C ABI tests on Android and
iOS. The core builds for `wasm32-unknown-unknown` and `thumbv7em-none-eabihf` (`no_std`
with `alloc`). MSRV is Rust 1.89.

## License

Licensed under either of
[Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
