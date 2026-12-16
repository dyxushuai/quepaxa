# kv-tokio

Networked key-value store over `quepaxa` and `quepaxa-multi`. Each replica runs a single-group log or a multi-shard group pool over TCP, mTLS, or QUIC, persists to an fsync or `io_uring` log, and serves both a line protocol and etcd's v3 KV gRPC API.

## Quick start

Run a 3-replica local cluster with `run-local.sh`, or start three processes by hand.

```sh
examples/kv-tokio/run-local.sh 5000 5
```

To run three replicas manually, build once and pass `--bootstrap` only when initializing empty `--data` directories.

```sh
cargo build --release -p kv-tokio --bin kv-tokio
MEMBERS="0=127.0.0.1:7100,1=127.0.0.1:7101,2=127.0.0.1:7102"

target/release/kv-tokio --id 0 --members "$MEMBERS" --client 127.0.0.1:7200 --etcd 127.0.0.1:2379 --data /tmp/kv0 --bootstrap &
target/release/kv-tokio --id 1 --members "$MEMBERS" --client 127.0.0.1:7201 --data /tmp/kv1 --bootstrap &
target/release/kv-tokio --id 2 --members "$MEMBERS" --client 127.0.0.1:7202 --data /tmp/kv2 --bootstrap &
```

Send line commands over TCP to any `--client` port.

```text
PUT k v
GET k
STALE k
STATS
```

On restart, omit `--bootstrap` so replicas recover durable records and refuse empty directories.

### Multi-group, admin isolation, and transport security

- **Multi-group sharded mode:** Pass `--shards S --groups G` (without `--etcd`, which is single-group only). Clients can target keys directly or prefix commands with `@<gid>`, and admins can run `SPLIT <parent> <child> <key> <ids>` and `MERGE <source> <target>`.
- **Admin isolation:** `RECONFIGURE`, `LEADERS`, `SPLIT`, and `MERGE` are disabled on `--client` by default unless `--admin-token SECRET` is configured without `--admin-listen`. For production, bind `--admin-listen ADDR` to a private/loopback interface AND require `--admin-token SECRET` (`AUTH SECRET` on the line connection; non-loopback `--admin-listen` without `--admin-token` is refused unless `--allow-unauthenticated-admin` is explicitly passed).
- **mTLS and QUIC:** Pass `--tls-ca`, `--tls-cert`, and `--tls-key` where each leaf certificate carries SAN URI `urn:quepaxa:node:<id>`. Add `--transport quic` for stream-isolated QUIC (QUIC requires mTLS). For local development only, build with `--features insecure-dev-tls` and pass `--tls-self-signed`.
- **Optional Cargo features:** `io-uring` (Linux `io_uring` WAL backend with automatic vectored fallback), `shuttle` (deterministic concurrency testing), and `insecure-dev-tls` (dev-only shared CA).

## Overview
Reference Tokio runtime crate (`kv-tokio`) for `quepaxa` and `quepaxa-multi`, providing single-group and sharded multi-group KV replicas over TCP/mTLS/QUIC, group-commit fsync/io_uring storage, etcd v3 KV gRPC and line front ends, local cluster scripts, and benchmark harnesses.

## Interface
- `Cargo.toml`: Package `kv-tokio` (`publish = false`) exposing `io-uring` (optional `io-uring` WAL backend), `shuttle` (swaps `std::sync`/`std::thread` for `shuttle` deterministic schedule testing), and `insecure-dev-tls` (dev-only `--tls-self-signed` PKI) features `[Cargo.toml:package]`, `[Cargo.toml:features]`.
- `build.rs`: Compiles `proto/etcd/api/etcdserverpb/rpc.proto` (and imported `mvccpb/kv.proto`) via `protox` and `tonic_prost_build` `[build.rs:main]`.
- `run-local.sh`: `[rate] [secs] [netem-delay-ms]` local cluster + `kv-bench` runner configured via `KV_SIZE`, `KV_GETS`, `KV_EGRESS`, `KV_NODES`, `KV_PORT`, `KV_CPUS`, `KV_FLAGS`, `KV_INLINE_BATCH_BYTES`, `KV_CONNS`, `KV_BENCH_CPUS`, `KV_BIN`, and `KV_DATA_ROOT` `[run-local.sh]`.
- bench: [./bench/README.md](./bench/README.md) - LAN/WAN comparison, multi-group redlines, SOSP'23 paper evaluation scripts, and `openraft-kv` baseline.
- `proto/` (vendored schemas): etcd v3.7.2 protobuf definitions (`etcd/api/{etcdserverpb,mvccpb}`) compiled via `build.rs`.
- src: [./src/README.md](./src/README.md) - `kv-tokio`, `kv-bench`, and `multi-bench` Rust sources.
- `tests/` (non-pruned test directory): Integration test suite (`cluster.rs`, `common/mod.rs`, `etcd_api.rs`, `membership.rs`, `multi_group.rs`, `sigterm_shutdown.rs`) run by `cargo test -p kv-tokio`.

## Invariants
- `build.rs` uses `protox` so building `kv-tokio` never depends on an external `protoc` installation `[build.rs:main]`.
- `run-local.sh` requires `1 <= KV_NODES <= 99`, passes `--bootstrap` to fresh node directories, waits up to 30 s for peer/client ports to become free before starting replicas, verifies every replica answers `STATS`, and cleans up its temporary data directory, `tc qdisc`, and `nft` table on `EXIT` `[run-local.sh:cleanup]`.
- Data directories default to `target/kv-data` (warned if on `tmpfs`) so durability `fsync` costs are exercised on real storage `[run-local.sh]`.

## Side Effects
- Build time: `build.rs` generates protobuf and Tonic gRPC bindings in `OUT_DIR` `[build.rs:main]`.
- `run-local.sh`: Builds release binaries (unless `KV_BIN` is set), spawns `KV_NODES` `kv-tokio` processes and `kv-bench`, writes temporary cluster state to `KV_DATA_ROOT`, runs `sudo tc` on `lo` when `KV_EGRESS` is non-empty or `netem-delay-ms != 0`, and invokes `systemd-run --user --scope` and `sudo nft` only when `KV_EGRESS` is non-empty `[run-local.sh]`.

## Verification
- Run: `cargo nextest run -p kv-tokio` (or `cargo test -p kv-tokio`)
