# examples

## Overview
Runnable reference applications, integration drivers, and benchmark harnesses built on top of the workspace crates.

## Subdirectories & Boundaries
- `kv-tokio`: [./kv-tokio/README.md](./kv-tokio/README.md) - Reference Tokio key-value store integrating `quepaxa` and `quepaxa-multi` with TCP/mTLS and QUIC 4-class QoS transports, group-commit `fsync` / Linux `io_uring` WAL durability, an etcd v3 KV gRPC and line front end, local cluster scripts, and LAN/WAN benchmark suites.
