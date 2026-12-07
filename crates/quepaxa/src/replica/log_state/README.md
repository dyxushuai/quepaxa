# log_state

## Overview
Ordered log progress watermarks, durable record replay, snapshot compaction/installation, checkpoint framing, and model-checking invariant checks (`L1`–`L5`) for `crates/quepaxa/src/replica/log_state.rs`.

## Interface
- `[replay.rs:RecoveredLog]`: `pub(in crate::replica)` struct containing recovered `log_state`, `content`, `incarnation`, `reservation`, `missing_decided`, and `started_slots`.
- `[replay.rs:LogState::recover]`, `[replay.rs:LogState::core_state]`, `[replay.rs:LogState::compact]`, `[replay.rs:LogState::install_snapshot]`, `[replay.rs:LogState::checkpoint_records]`: `pub(in crate::replica)` durable recovery, snapshot compaction/installation, and checkpoint serialization methods.
- `[watermarks.rs:SnapshotFloor]`, `[watermarks.rs:Watermarks]`: `pub(super)` compaction state (`Zero`, `Compacted { next, core_state }`) and progress watermarks (`floor`, `emitted`, `held`, `committed`) with `at_floor`, `advance_committed`, `advance_held`, `set_held_to_committed`, `advance_emitted`, `compact`, and `install_snapshot`.
- `[inspect.rs:LogState::check_invariants]`: `pub(in crate::replica)` (`#[cfg(any(test, feature = "model"))]`) verifier for `L1`–`L5`.
- `[inspect.rs:LogState::record_decided_step]`, `[inspect.rs:LogState::register_views]`, `[inspect.rs:LogState::decided_here_views]`, `[inspect.rs:LogState::decided_views]`, `[inspect.rs:LogState::observe_from]`, `[inspect.rs:LogState::register_view]`: `pub(in crate::replica)` (`#[cfg(feature = "model")]`) state-inspection hooks.

## Invariants
- `[watermarks.rs:Watermarks::assert_invariants]`, `[inspect.rs:LogState::check_invariants]`: Enforce `L1` (`floor <= emitted <= committed` and `floor <= held <= committed`), `L2` (neither `log` nor `registers` retains slots below `floor`), `L3` (every slot in `floor..committed` is present in `log`), `L4` (`applied_schedule.fits(emitted)` and `schedule.fits(committed)`), and `L5` (`was_member` is true whenever `schedule.knows(me)` or `registers` is non-empty).
- `[replay.rs:LogState::recover]`: Rejects corrupt records (`step > MAX_STEP`, `slot.0 > MAX_SLOT`, `incarnation` overflow, invalid `Reservation`, or `PinError::Mismatch`) and mismatched `CoreState::leaders != cfg.leaders()`; trims `log` and `registers` below `floor`, removes registers already decided, and pins decided slot references after all `Data` records are restored.
- `[replay.rs:LogState::compact]`, `[replay.rs:LogState::install_snapshot]`: Validate `CoreState` cluster ID, members, leaders, and `through`; `compact` rejects `state.next > emitted` and returns `Ok(None)` if `state.next <= floor`, while `install_snapshot` is a no-op (`Ok(None)`) unless `state.next > emitted`.
- `[replay.rs:LogState::checkpoint_records]`: Encodes `Record::Data` before `Record::Recorder` and `Record::Decided` frames (durability promise 1).
- Timing-free safety core: no module in `log_state` reads clocks or `Timestamp`.

## Side Effects
- `[replay.rs:LogState::recover]`: Consumes an iterator of durable `Bytes` frames to build `LogState` and `content::Store`.
- `[replay.rs:LogState::compact]`, `[replay.rs:LogState::install_snapshot]`, `[watermarks.rs:Watermarks]`: Mutate `watermarks`, `log`, `registers`, `schedule`, `applied_schedule`, `dedup`, and `was_member`.

## Verification
- Run: `cargo test -p quepaxa`
