# examples

## Overview
Standalone CLI example binaries exercising `quepaxa_sim::Sim` for ad-hoc preset debugging and multi-region WAN leader-placement latency evaluation.

## Interface
- `[debug.rs:main]`: Binary (`RUSTFLAGS="--cfg=quepaxa_model" cargo run --profile sim -p quepaxa-sim --example debug -- <preset> <nodes> <seed>`) running `SimConfig` presets `0` (calm), `1` (hostile), `2` (default, `durability_stress`), `3` (hostile with `spares = 2, reconfigure = 2`), and `4` (calm with last replica absent until heal and `heal_budget_ms = 300`).
- `[wan_leaders.rs:main]`: Binary (`RUSTFLAGS="--cfg=quepaxa_model" cargo run --release -p quepaxa-sim --example wan_leaders -- [seeds]`) evaluating fault-free 5-region (`REGIONS`, `RTT_MS`) WAN commit latency percentiles (`p50`, `p90`, `p99`) across each choice of initial leader site.

## Invariants
- `[debug.rs:main]`: Requires 3 integer CLI arguments (`<preset> <nodes> <seed>`) with `nodes >= 1`, supports `-h`/`--help`, and exits non-zero on invalid arguments or `Sim::run()` failure.
- `[wan_leaders.rs:main]`: Requires `seeds >= 1`, configures symmetric half-RTT `links_ms` (`RTT_MS[a][b] / 2`), disables compaction (`compact_every: None`) so instant simulator snapshots do not mask WAN latencies, and exits non-zero if any `Sim::run()` returns `Err`.

## Side Effects
- `[debug.rs:main]`: Reads `std::env::args` and writes summary counters to `stdout` or usage/errors to `stderr`.
- `[wan_leaders.rs:main]`: Reads `std::env::args`, `WAN_PROPOSE`, and `WAN_METRICS` environment variables; prints latency tables to `stdout` and optional per-seed `report.metrics` to `stderr`.

## Verification
- Run: `RUSTFLAGS="--cfg=quepaxa_model" cargo nextest run --cargo-profile sim -p quepaxa-sim`
