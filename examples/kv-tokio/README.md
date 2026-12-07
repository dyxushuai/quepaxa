# kv-tokio

## Overview
Reference Tokio runtime crate (`kv-tokio`) for `quepaxa` and `quepaxa-multi`, providing single-group and sharded multi-group KV replicas over TCP/mTLS/QUIC, group-commit fsync/io_uring storage, etcd v3 KV gRPC and line front ends, local cluster scripts, and benchmark harnesses.

## Interface
- `Cargo.toml`: Package `kv-tokio` (`publish = false`) exposing `io-uring` (optional `io-uring` WAL backend) and `shuttle` (swaps `std::sync`/`std::thread` for `shuttle` deterministic schedule testing) features `[Cargo.toml:package]`, `[Cargo.toml:features]`.
- `build.rs`: Compiles `proto/etcd/api/etcdserverpb/rpc.proto` (and imported `mvccpb/kv.proto`) via `protox` and `tonic_prost_build` `[build.rs:main]`.
- `run-local.sh`: `[rate] [secs] [netem-delay-ms]` local cluster + `kv-bench` runner configured via `KV_SIZE`, `KV_GETS`, `KV_EGRESS`, `KV_NODES`, `KV_PORT`, `KV_CPUS`, `KV_FLAGS`, `KV_INLINE_BATCH_BYTES`, `KV_CONNS`, `KV_BENCH_CPUS`, `KV_BIN`, and `KV_DATA_ROOT` `[run-local.sh]`.
- bench: [./bench/README.md](./bench/README.md) - LAN/WAN comparison, multi-group redlines, SOSP'23 paper evaluation scripts, and `openraft-kv` baseline.
- `proto/` (vendored schemas): etcd v3.7.2 protobuf definitions (`etcd/api/{etcdserverpb,mvccpb}`) compiled via `build.rs`.
- src: [./src/README.md](./src/README.md) - `kv-tokio`, `kv-bench`, and `multi-bench` Rust sources.
- `tests/` (non-pruned test directory): Integration test suite (`cluster.rs`, `common/mod.rs`, `etcd_api.rs`, `membership.rs`) run by `cargo test -p kv-tokio`.

## Invariants
- `build.rs` uses `protox` so building `kv-tokio` never depends on an external `protoc` installation `[build.rs:main]`.
- `run-local.sh` requires `1 <= KV_NODES <= 99`, waits up to 30 s for peer/client ports to become free before starting replicas, verifies every replica answers `STATS`, and cleans up its temporary data directory, `tc qdisc`, and `nft` table on `EXIT` `[run-local.sh:cleanup]`.
- Data directories default to `target/kv-data` (warned if on `tmpfs`) so durability `fsync` costs are exercised on real storage `[run-local.sh]`.

## Side Effects
- Build time: `build.rs` generates protobuf and Tonic gRPC bindings in `OUT_DIR` `[build.rs:main]`.
- `run-local.sh`: Builds release binaries (unless `KV_BIN` is set), spawns `KV_NODES` `kv-tokio` processes and `kv-bench`, writes temporary cluster state to `KV_DATA_ROOT`, runs `sudo tc` on `lo` when `KV_EGRESS` is non-empty or `netem-delay-ms != 0`, and invokes `systemd-run --user --scope` and `sudo nft` only when `KV_EGRESS` is non-empty `[run-local.sh]`.

## Verification
- Run: `cargo test -p kv-tokio`
