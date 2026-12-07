# quepaxa-multi

## Overview
Workspace crate (`#![no_std]`) providing the multi-group Sans-IO QuePaxa coordinator (`MultiShard`), zero-copy packet header routing, cross-group persist batching, priority-ordered outbound batching, snapshot concurrency and byte budgeting, active-only timer tracking, online split and merge orchestration, guide documentation (`docs/`), and `#[cfg(kani)]` formal proofs. Exposes an optional `model` feature (`quepaxa/model`) for deterministic state fingerprinting.

## Subdirectories & Boundaries
- `docs`: guide chapters ([`./docs/driving.md`](./docs/driving.md), [`./docs/snapshots.md`](./docs/snapshots.md), [`./docs/lifecycle.md`](./docs/lifecycle.md)) embedded by `src/guide.rs` with runnable doctests.
- `src`: [./src/README.md](./src/README.md) - Core `#![no_std]` coordinator, routing, batching, budget, lifecycle, metrics, window allocation, guide modules, `#[cfg(kani)]` proofs, and `MultiShard` modules.

## Verification
- `cargo test -p quepaxa-multi`
- `cargo test -p quepaxa-multi --doc`
- `cargo kani -p quepaxa-multi`
