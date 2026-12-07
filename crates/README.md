# crates

## Overview
Workspace library and verification crates implementing the sans-IO `quepaxa` consensus core, its multi-group `quepaxa-multi` coordinator, its stable C ABI bindings (`quepaxa-ffi`), and its deterministic simulator and model checker (`quepaxa-sim`).

## Subdirectories & Boundaries
- `quepaxa`: [./quepaxa/README.md](./quepaxa/README.md) - Core `#![no_std]` (`alloc`) sans-IO QuePaxa consensus engine (`Replica`, `Config`, `Action`, `Input`), Wire v4 and Durable v4 framing, runnable in-memory examples, and Criterion hot-path benchmarks.
- `quepaxa-multi`: [./quepaxa-multi/README.md](./quepaxa-multi/README.md) - `#![no_std]` multi-group coordinator (`MultiShard`) providing zero-copy header routing, cross-group `PersistBatch` and priority-ordered `OutboundBatch` coalescing, `SnapshotBudget`, and online Split/Merge lifecycles.
- `quepaxa-ffi`: [./quepaxa-ffi/README.md](./quepaxa-ffi/README.md) - Stable C ABI v1.0 crate (`cdylib`, `staticlib`, `rlib`) exporting `qpx_*` handles and operations, generated `quepaxa.h`, and a C smoke example.
- `quepaxa-sim`: [./quepaxa-sim/README.md](./quepaxa-sim/README.md) - Internal (`publish = false`) deterministic simulators (`Sim`, `MultiSim`), delay-bounded model checker (`model::check`), and protocol/custody/linearizability oracles.
