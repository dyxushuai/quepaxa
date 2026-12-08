# quepaxa-ffi

## Overview
Stable C ABI crate (`cdylib`, `staticlib`, and `rlib` defined in `Cargo.toml`) exposing the sans-IO `quepaxa::Replica` consensus engine to C, C++, Go, Swift, and other FFI consumers. Alongside the Rust implementation, the crate tracks its `cbindgen` configuration (`cbindgen.toml`), the generated C/C++ header, the 39-symbol C ABI 1.2 export list (`symbols.txt`), a C smoke example (`examples/smoke.c`), and Rust integration tests (`tests/c_abi.rs`, `tests/abi_freeze.rs`).

## Subdirectories & Boundaries
- `src`: [./src/README.md](./src/README.md) - Rust C ABI implementation (`qpx_config`, `qpx_replica`, panic/poisoning/busy guards, action draining, config/metric/query/operation entry points).
- `include`: [./include/README.md](./include/README.md) - Generated `quepaxa.h` C/C++ header (`QUEPAXA_H`) declaring all v1.2 C ABI constants, structs, and functions.
- `examples`: [./examples/README.md](./examples/README.md) - Standalone C smoke example (`smoke.c`) exercising a 3-replica in-process cluster over the C ABI.
- `tests/` (non-pruned test directory): Rust C ABI integration test suite (`tests/c_abi.rs`, `tests/abi_freeze.rs`).

## Verification
- Run: `cargo test -p quepaxa-ffi`
