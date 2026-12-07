# quepaxa-multi

## Overview
Workspace crate (`#![no_std]`) providing the multi-group Sans-IO QuePaxa coordinator (`MultiShard`), zero-copy packet header routing, cross-group persist batching, priority-ordered outbound batching, snapshot concurrency/byte budgeting, active-only timer tracking, and online Split/Merge orchestration. Exposes an optional `model` feature (`quepaxa/model`) for deterministic state fingerprinting.

## Subdirectories & Boundaries
- `src`: [./src/README.md](./src/README.md) - Core `#![no_std]` coordinator, routing, batching, budget, lifecycle, metrics, window allocation, and `MultiShard` modules.
