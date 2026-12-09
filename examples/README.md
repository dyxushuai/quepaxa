# examples

Runnable examples and reference applications built on `quepaxa`, `quepaxa-multi`, and `quepaxa-ffi`.

## Quick start

| Target | Command | What it shows |
|---|---|---|
| In-memory core cluster | `cargo run -p quepaxa --example cluster` | Three replicas, leader fast path, linearizable read |
| Crash and snapshot catch-up | `cargo run -p quepaxa --example restart` | Log recovery, compaction, lagging replica snapshot install |
| Membership reconfiguration | `cargo run -p quepaxa --example membership` | Member replacement and preferred leader rotation |
| C ABI loop (`smoke.c`) | `cargo build --release -p quepaxa-ffi && cc -std=c11 -I crates/quepaxa-ffi/include crates/quepaxa-ffi/examples/smoke.c target/release/libquepaxa_ffi.a -lpthread -ldl -lm -o /tmp/qpx_smoke && /tmp/qpx_smoke` | Three in-process C replicas and snapshot round-trip |
| Simulator preset runner | `RUSTFLAGS="--cfg=quepaxa_model" cargo run --profile sim -p quepaxa-sim --example debug -- 0 3 1` | Fault injection and durability stress runs |
| WAN leader placement | `RUSTFLAGS="--cfg=quepaxa_model" cargo run --release -p quepaxa-sim --example wan_leaders -- 1` | Five-region commit latency by initial leader site |
| Local 3-node KV cluster | `examples/kv-tokio/run-local.sh 5000 5` | Networked `kv-tokio` replicas and `kv-bench` load |

## Overview

Runnable reference applications, integration drivers, and benchmark harnesses built on top of the workspace crates.

## Subdirectories & Boundaries

- `kv-tokio`: [./kv-tokio/README.md](./kv-tokio/README.md) - Reference Tokio key-value store integrating `quepaxa` and `quepaxa-multi` with TCP/mTLS and QUIC 4-class QoS transports, group-commit `fsync` / Linux `io_uring` WAL durability, an etcd v3 KV gRPC and line front end, local cluster scripts, and LAN/WAN benchmark suites.
- `crates/quepaxa/examples`: [../crates/quepaxa/examples/README.md](../crates/quepaxa/examples/README.md) - Single-process sans-IO core cluster drivers.
- `crates/quepaxa-ffi/examples`: [../crates/quepaxa-ffi/examples/README.md](../crates/quepaxa-ffi/examples/README.md) - C11 `quepaxa.h` host integration example.
- `crates/quepaxa-sim/examples`: [../crates/quepaxa-sim/examples/README.md](../crates/quepaxa-sim/examples/README.md) - Deterministic simulator CLI drivers.
