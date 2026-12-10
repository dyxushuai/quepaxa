# bin

## Overview
Auxiliary benchmark binaries packaged with `kv-tokio`: the `multi-bench` redline launcher and the `kv-bench` open-loop load generator.

## Interface
- `multi-bench`: Thin launcher binary forwarding all CLI arguments (`std::env::args().skip(1)`, e.g. `--mode <idle-groups|wal-scaling|snapshot-isolation>`) verbatim to `kv-tokio redline ...` `[multi-bench.rs:main]`, `[../redline.rs:parse_args]`.
- kv-bench: [./kv-bench/README.md](./kv-bench/README.md) - Open-loop Poisson load generator for `kv-tokio`'s line protocol and etcd's v3 KV gRPC API.

## Invariants
- `multi-bench` looks for a sibling `kv-tokio` binary next to `std::env::current_exe()`, falling back to `cargo run --release -p kv-tokio --bin kv-tokio [--features io-uring] -- redline` (passing `--features io-uring` on Linux only) if absent `[multi-bench.rs:main]`.

## Side Effects
- Spawns a child `kv-tokio` or `cargo` process, inherits stdio, and forwards its exit status `[multi-bench.rs:main]`.

## Verification
- Run: `cargo test -p kv-tokio`
