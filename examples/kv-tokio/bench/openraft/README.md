# openraft

## Overview
Standalone Cargo package (`openraft-kv`) and container build isolating Openraft 0.10.1 from the root workspace to provide an etcd v3 KV gRPC baseline for WAN and LAN benchmarks.

## Interface
- `Cargo.toml`: Standalone `[workspace]` defining package `openraft-kv` (`edition = "2024"`, `rust-version = "1.89"`, `publish = false`) `[Cargo.toml:package]`.
- `build.rs`: Compiles `proto/raft.proto` and the vendored etcd v3 KV protos (`../../proto` or Docker `vendor-proto`) via `protox` + `tonic_prost_build` `[build.rs:main]`.
- `Dockerfile`: Multi-stage Debian bookworm image building `--release --locked --bin openraft-kv` into `/usr/local/bin/openraft-kv` `[Dockerfile]`.
- proto: [./proto/README.md](./proto/README.md) - Internal `openraftkv.RaftPeer` consensus, forwarding, and control protobuf schema.
- src: [./src/README.md](./src/README.md) - `openraft-kv` server, binary codec, WAL log store, state machine, and HTTP/2 transport implementation.

## Invariants
- Empty `[workspace]` table in `Cargo.toml` isolates `openraft-kv` dependencies from the root workspace `[Cargo.toml:workspace]`.
- `build.rs` selects `../../proto` in a repository checkout and `vendor-proto` inside the Docker build context without requiring a system `protoc` `[build.rs:main]`, `[Dockerfile]`.

## Side Effects
- Build time: `build.rs` generates Rust protobuf and Tonic gRPC code into `OUT_DIR` and emits `cargo:rerun-if-changed` directives `[build.rs:main]`.

## Verification
- Run: `cargo test --manifest-path examples/kv-tokio/bench/openraft/Cargo.toml`
