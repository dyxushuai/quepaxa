# placement

## Overview
Leader-placement policy state machine (tenure tracking, hysteresis, exclusion backoff, and tied-member exploration) and round-trip/write-rate ranking helpers for `crates/quepaxa/src/replica/placement.rs`.

## Interface
- `[policy.rs:PROBE_INTERVAL]`, `[policy.rs:WRITE_FLOOR]`: `pub(in crate::replica)` constants (`1_000_000_000` ns probe period, `8` smoothed writes floor).
- `[policy.rs:Periods]`, `[policy.rs:Tenure]`, `[policy.rs:Pending]`, `[policy.rs:Target]`, `[policy.rs:Exclusion]`, `[policy.rs:Led]`, `[policy.rs:Policy]`: `pub(in crate::replica)` policy state machine types (`Led::{add, mean, spans, measured}` and `Policy::{new, target, moving, excluded, led, on_order_applied, on_restart, sample, on_submitted, on_resolved, decide}`); parent `../placement.rs` defines `pub(super)` `PROBE_INTERVAL`, `FRESH_FOR`, `ACTIVE_FOR`, `Periods`, `PeerTables`, and `fresh` (documented in `../README.md`).
- `[ranking.rs:fold_rates]`, `[ranking.rs:writers_tail]`, `[ranking.rs:RttView]`, `[ranking.rs:reorder_with_first]`: `pub(super)` write-rate exponential smoothing, writer-weighted p90 commit tail aggregation, RTT cost calculation (`fresh_rtt`, `quorum_rtt_estimate`, `cost`, `costs`, `placed_order`), and member list reordering.

## Invariants
- `[policy.rs:Policy::on_submitted]`, `[policy.rs:Policy::decide]`: At most one placement order change can be `Pending::Moving` at a time (`debug_assert!(self.moving().is_none())`).
- `[policy.rs:Policy::decide]`: Emits a sustained-gain move when `writes >= WRITE_FLOOR`, `moving()` is `None`, the leader has a known cost, `changed_at` is outside `periods.hold`, and a non-excluded candidate holds `cost <= 80%` of current and gain `> writes * TIE_SLACK` for `periods.sustain` with round gaps `<= 2 * PROBE_INTERVAL`; when no candidate holds a 20% gain, falls back to `[policy.rs:Policy::explore]`.
- `[policy.rs:Policy::explore]`: Explores tied members (`<= 1.1x + TIE_SLACK` of current leader cost) only after `periods.sustain` of tenure with `Led::measured` samples (`MIN_ROUNDS = 10`, age `< STALE_HOLDS * hold`), skipping members demoted within `4 * hold` (without re-checking `self.held(now, hold)` for unmeasured tied members), and exploits a faster measured leader only when `worse_than` (> 3 standard errors) and `l.mean() * 11 < mine.mean() * 10` both hold.
- `[policy.rs:Policy::on_order_applied]`: Initializes `Exclusion.factor = 1` on the first unplanned rotation (`!decided`) and doubles `factor` on subsequent unplanned rotations, excluding the demoted leader for `hold * factor`.
- `[ranking.rs:writers_tail]`: Returns `None` unless writers accounting for at least half the smoothed write rate (`2 * weight >= total`) reported a fresh tail sample.
- `[ranking.rs:RttView::cost]`: Returns `None` unless `c == me` or `c` has a fresh peer table, and fresh RTT paths exist for every active writer in `members` and a majority quorum of `members`.

## Side Effects
- `[policy.rs:Policy]`: Pure in-memory state transitions (`tenure`, `pending`, `last_round`, `changed_at`, `excluded`, `led`); performs no I/O, reads no clocks, and has no access to `Replica`.
- `[ranking.rs:fold_rates]`: Mutates the `rates` `BTreeMap` in place and drops inactive or departed origins.

## Verification
- Run: `cargo test -p quepaxa`
