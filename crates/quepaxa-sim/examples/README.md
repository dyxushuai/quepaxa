# examples

## Overview
Standalone CLI example binaries exercising `quepaxa_sim::Sim` for ad-hoc preset debugging and multi-region WAN leader-placement latency evaluation.

## Interface
- `[debug.rs:main]`: Binary (`cargo run -p quepaxa-sim --example debug -- <preset> <nodes> <seed>`) running `SimConfig` presets `0` (calm), `1` (hostile), `3` (hostile with `spares = 2, reconfigure = 2`), `4` (calm with last replica absent until heal and `heal_budget_ms = 300`), and default (`durability_stress`).
- `[wan_leaders.rs:main]`: Binary (`cargo run --release -p quepaxa-sim --example wan_leaders [seeds]`) evaluating fault-free 5-region (`REGIONS`, `RTT_MS`) WAN commit latency percentiles (`p50`, `p90`, `p99`) across each choice of initial leader site.

## Invariants
- `[debug.rs:main]`: Requires 3 integer CLI arguments (`<preset> <nodes> <seed>`).
- `[wan_leaders.rs:main]`: Configures symmetric half-RTT `links_ms` (`RTT_MS[a][b] / 2`), disables compaction (`compact_every: None`) so instant simulator snapshots do not mask WAN latencies, and panics if any `Sim::run()` returns `Err`.

## Side Effects
- `[debug.rs:main]`: Reads `std::env::args` and writes summary counters or failure messages to `stdout`.
- `[wan_leaders.rs:main]`: Reads `std::env::args`, `WAN_PROPOSE`, and `WAN_METRICS` environment variables; prints latency tables to `stdout` and optional per-seed `report.metrics` to `stderr`.

## Verification
- Run: `cargo test -p quepaxa-sim`
