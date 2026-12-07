# quepaxa

## Overview
Core `no_std + alloc` QuePaxa consensus crate (`Cargo.toml`): sans-IO `Replica` state machine, Wire v4 and Durable v4 framing, runnable in-memory cluster examples, and Criterion hot-path benchmarks.

## Subdirectories & Boundaries
- benches: [./benches/README.md](./benches/README.md) - Criterion benchmark suite covering `Replica` propose-to-commit hot paths, 10k-slot compaction, zero-copy `Data` broadcast, and outbound packet coalescing.
- examples: [./examples/README.md](./examples/README.md) - Runnable multi-replica example binaries (`cluster`, `membership`, `restart`) built over the shared in-memory `Cluster` driver (`./examples/common/README.md`).
- src: [./src/README.md](./src/README.md) - `#![no_std]` consensus library (`Replica`, `Config`, `Action`, `Input`, Wire v4/Durable v4 codecs, `Store`, `Dedup`, `Schedule`, `SlotProposer`, `Register`, `PipelineTuner`, and `guide` docs).

## Verification
- Run: `cargo test -p quepaxa`
