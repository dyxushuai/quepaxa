# pipeline_tuner

## Overview
Window scoring math, power-of-two ladder helpers, bounded p90 sample windows, live peer commit-lag tracking, and `proptest` suites for `crates/quepaxa/src/pipeline_tuner.rs`.

## Interface
- `[scoring.rs:Mode]`: `pub(super)` tuner state enum (`Warmup`, `Exploit`, `DrainProbe`, `Probe`).
- `[scoring.rs:ProbeEval]`, `[scoring.rs:min_window_duration]`, `[scoring.rs:update_min_rtt]`, `[scoring.rs:demand_bpr_and_needed]`, `[scoring.rs:regime_shifted]`, `[scoring.rs:probe_won]`, `[scoring.rs:build_ladder]`, `[scoring.rs:next_rung]`, `[scoring.rs:prev_rung]`, `[scoring.rs:ceil_rung]`: `pub(super)` window scoring, demand-floor, ladder arithmetic helpers, and constants (`MAX_LADDER`, `MIN_SLOTS`, `MIN_LOW_RATE_SLOTS`, `MIN_PROBE_NS`, `MAX_PROBE_NS`, `MIN_EXPLOIT_NS`, `MAX_EXPLOIT_NS`, `MAX_WINDOW_NS`, `EARLY_ABORT_LAG_SLACK_NS`, `PROBE_LAG_SLACK_NS`).
- `[window.rs:TailWindow]`: `pub(super)` fixed-memory stride-2 decimated p90 latency reservoir (`new`, `reset`, `push`, `is_empty`, `p90`).
- `[window.rs:PeerReport]`, `[window.rs:PeerTracker]`: `pub(super)` `DECIDED_RING` (64-slot) timestamp ring and sorted per-peer lag/stall tracker (`new`, `clear_peers`, `note_decided`, `observe`, `max_lag_ns`, `prune`, `reset_window`).
- `[window.rs:smooth_u64]`, `[window.rs:smooth_u128]`: `pub(super)` EWMA smoothing functions.
- `[prop_tests.rs:build_ladder_and_bounds_hold]`, `[prop_tests.rs:finish_window_probe_never_panics_and_stays_bounded]`, `[prop_tests.rs:state_transitions_preserve_window_bounds]`, `[prop_tests.rs:peer_tracker_ignores_out_of_order_commits]`: `proptest` property suites for ladder, window, and peer-tracker invariants.

## Invariants
- `[scoring.rs:build_ladder]`: For `1 <= max_w <= 128`, builds a strictly ascending rung array starting at `1`, ending at `max_w`, with `len <= MAX_LADDER` (8); returns `len == 0` if `max_w == 0` and stops at `128` if `max_w > 128`.
- `[scoring.rs:update_min_rtt]`: Never drifts `min_rtt` upward while `distress == true`, keeping overload queuing from inflating `w_floor`.
- `[scoring.rs:probe_won]`: Requires `!distress`, `peer_lag <= origin_lag + max(30%, PROBE_LAG_SLACK_NS)`, at least `max(8%, 10 ms)` latency improvement for upward probes, and `current >= w_floor` with at most `max(5%, 5 ms)` regression for downward probes.
- `[window.rs:PeerTracker::observe]`: Ignores out-of-order reports (`peer_committed < last_committed`) and resets continuous lag streaks when silence exceeds `silence_limit_ns`.

## Side Effects
- `[window.rs:PeerTracker]`, `[window.rs:TailWindow]`: Mutate bounded in-memory sample arrays, peer lag records, and decided-timestamp ring slots.

## Verification
- Run: `cargo test -p quepaxa`
