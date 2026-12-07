# verification/verus

## Overview
Verus deductive verification ports of critical state machines and data structures from `crates/quepaxa`, paired with a runner (`prove.sh`) that verifies every module and plants known regression bugs (`bugs`) that Verus must reject.

## Interface
- `[prove.sh:verus]`: Fetches/verifies Verus (`0.2026.10.04.426d8b0`, toolchain `1.98.1-x86_64-unknown-linux-gnu`), proves all 10 Verus modules (`gate.rs`, `dedup.rs`, `schedule.rs`, `disk_health.rs`, `placement.rs`, `retirement.rs`, `entries.rs`, `recovery.rs`, `follow.rs`, `content.rs`), and runs `sed`-planted bug checks (`bugs`).
- `[gate.rs:Gate]`: Durability gate (`new`, `write`, `checkpoint`, `send`, `send_after_durable`, `hold`, `after_durable`, `flush`, `persisted`, `fence`) tracking ghost write counts `w`, per-persist coverage `cover`, and replay log `recs`.
- `[dedup.rs:Dedup]`, `[dedup.rs:Window]`: Commit-time deduplication (`new`, `contains`, `first_time`) retaining `INCARNATIONS_KEPT = 4` incarnations per origin.
- `[schedule.rs:Schedule]`: Leader/membership schedule (`with_order`, `leader`, `observe`, `reconfigure`) with constants `LAG = 64`, `ROTATE_AFTER = 8`, `MAX_SLOT`.
- `[disk_health.rs:Disk]`, `[disk_health.rs:Health]`, `[disk_health.rs:Latch]`, `[disk_health.rs:late]`: Async disk health tracker (`new`, `issued`, `completed`, `decided_elsewhere`, `health`, `alone_at`, `stall_persists`), step-aside latch, and `late` hedging deadline calculation.
- `[placement.rs:Policy]`, `[placement.rs:Led]`, `[placement.rs:Pending]`: Leader placement state machine (`new`, `on_order_applied`, `on_restart`, `sample`, `on_submitted`, `on_resolved`, `decide`) with `PROBE_INTERVAL`, `MIN_ROUNDS`, `STALE_HOLDS`, `TIE`, `TIE_SLACK`, `WRITE_FLOOR`.
- `[retirement.rs:Retirement]`, `[retirement.rs:removal]`, `[retirement.rs:check_retired]`: Graceful member removal and barrier draining (`Phase::Idle`, `Draining`, `Confirmed`, `Retired`, `note_progress`, `check`, `submitted`, `committed`, `fence`).
- `[entries.rs:Entries]`, `[entries.rs:Dedup]`, `[entries.rs:Item]`, `[entries.rs:Own]`, `[entries.rs:Batch]`: Entry lifecycle and O(1) counters (`proposable`, `start`, `submit`, `route`, `received`, `resolved`, `applied`, `dedup_grew`, `prune`, `new_batch`, `cut`, `takeover`, `lost_slot_kept`, `lost_slot`, `lost_lead`, `leave_epoch`, `step_aside`, `suspect`, `late`, `installed_snapshot`, `fence`, `waiting`).
- `[recovery.rs:Phase]`, `[recovery.rs:CatchUp]`, `[recovery.rs:Reservation]`, `[recovery.rs:Host]`: Restart recovery phase (`Recovering`, `Live`, `Fenced`), peer catch-up and `Body::Data` deferral (`read_catch_up_from`, `catch_up_window`, `catch_up_lag`, `on_message_catch_up`, `fire_catch_up`, `verify_deferred_data_voting`, `verify_outside_observer_ignores_defer`), and durable top-priority `Reservation` fence (`Host::fresh`, `start`, `send_request`, `durable_one`, `release`, `checkpoint`, `restart`).
- `[follow.rs:Follow]`, `[follow.rs:Poll]`: Follower poll state machine (`new`, `arm`, `arm_if_idle`, `postpone`, `stop`, `prefer`, `on_heard`, `deadline`, `fire`) with `IDLE_PROBE_EVERY = 4`.
- `[content.rs:Store]`, `[content.rs:Held]`, `[content.rs:Fetch]`, `[content.rs:raise_floor_fetches]`: Unpinned loose-byte store eviction (`new`, `insert`, `keep`, `release`, `mark_checkpointed`, `raise_floor`) and active-waiter fetch slot synchronization.

## Invariants
- Durability ordering: `[gate.rs:Gate::inv]` enforces that every emitted `Send` or returned `Eff` has `need@ <= durable()`, `Persist` actions match `recs@` and `store()`, and `fence` stops further writes/releases.
- Monotonic deduplication: `[dedup.rs:Dedup::inv]` ensures `contains` equals `covered` and `first_time` is monotonic (`covered` entries remain covered forever for `id < u64::MAX`).
- Schedule window & generation: `[schedule.rs:Schedule::inv]` guarantees `window_kept` over `[slot, slot + LAG)`, non-empty orders (`well_formed`), monotonic `generation`, and rejection of stale `reconfigure` calls (`base != self.generation`).
- Disk health & hedging: `[disk_health.rs:Disk::inv]` enforces monotonic event timestamps (`clock@`), `SharedStall` persistence across time (`stall_persists`), `late` returning `None` only during `SharedStall` when `!aside` and bounding wake-ups by `4 * hedge_max`, and alternating `Latch` transitions.
- Placement & retirement: `[placement.rs:Policy::inv]` keeps the active leader's samples from its current tenure (`>= since + 2 * PROBE_INTERVAL`), prevents `decide` from returning excluded members or proposing during `Pending::Moving`; `[retirement.rs:Retirement::inv]` ensures monotonic `Phase` progression per epoch, once-per-epoch reporting, and non-retirement of never-voting observers (`!was_member`).
- Entries & recovery: `[entries.rs:Entries::inv]` enforces `e1` (unique placement of non-copied own entries), `fwd_owned` (`forwarded ⊆ own`), `counted` (`foreign`, `changes`, `unslotted`), `due`, and `kept` (E2/E3 conservation); `[recovery.rs:Host::inv]` prevents restarting replicas from proposing at top priority in any slot `<=` a durable pre-crash reservation or escaped top-priority request, rejects `recovered(Some(u64::MAX))`, and preserves `Body::Data` deferral (`defer_since`) and `CatchUp::inv`.
- Follower & content custody: `[follow.rs:Follow::inv]` bounds `idle_polls <= IDLE_PROBE_EVERY` and keeps `Poll::Alternate(t)` distinct from `peer`; `[content.rs:Store::inv]` keeps `loose <= cap`, never evicts pinned (`kept || (has_slot && slot >= floor)`) batches, and `[content.rs:raise_floor_fetches]` keeps every active waiter fetch at `slot >= floor`.
- Canary completeness: `[prove.sh:bugs]` fails if any `sed`-mutated proof still verifies (`MISSED`), fails to apply (`STALE`), or fails before verification (`BROKEN`).

## Side Effects
- `[prove.sh:tools]`: Downloads and SHA-256 verifies the pinned Verus release into `target/verus-<digest>/`, installs Rust toolchain `1.98.1-x86_64-unknown-linux-gnu` via `rustup` if absent, and writes mutated `.rs` files and verification logs into `target/verus-work/`.

## Verification
- Run: `./verification/verus/prove.sh` (Linux `x86_64` only)
