# quepaxa-sim

## Overview
Internal workspace crate (`publish = false`) providing deterministic single-group and multi-group simulation, delay-bounded model checking, and protocol/linearizability/custody invariant oracles against `quepaxa` and `quepaxa-multi` with the `model` feature enabled.

## Subdirectories & Boundaries
- `examples`: [./examples/README.md](./examples/README.md) - Standalone CLI binaries (`debug`, `wan_leaders`) for preset debugging and WAN leader-placement experiments.
- `src`: [./src/README.md](./src/README.md) - Deterministic simulators (`Sim`, `MultiSim`), delay-bounded model checker (`model`), global/custody/KV oracles, PRNG, and trace logging.
