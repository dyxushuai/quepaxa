# model

## Overview
Delay-bounded systematic model checker exploring schedules over real `quepaxa::Replica` instances. Enumerates schedules deviating at most `cfg.deviations` times and crashing at most `cfg.crashes` times from a deterministic arrival-order default schedule, deduplicating by state fingerprint and checking protocol, linearizability, and custody invariants on every state.

## Interface
- `[mod.rs:check]`: `pub fn check(cfg: &ModelConfig) -> Result<ModelReport, String>` exploring the bounded schedule space and returning coverage metrics or the violating schedule path.
- `[mod.rs]`: Re-exports `ModelConfig` and `ModelReport` from `crate::config`.
- `[mod.rs:MNode]`, `[mod.rs:Event]`, `[mod.rs:Step]`, `[state.rs:State]`, `[steps.rs:settle]`, `[steps.rs:replay]`: Internal exploration state, step transitions (`Run`, `Lose`, `Duplicate`, `Timeout`, `Heal`, `Isolate`, `CutLink`, `Crash`), default-schedule settling (`SETTLE_STEPS = 5_000`), and trace replay helper.

## Invariants
- `[state.rs:State::node_mut]`, `[state.rs:State::fingerprint]`: Enforces `< 64` nodes for the `touched` bitmask and asserts `touched == 0` when computing `State::fingerprint` so stale cached `node_fp` / `replica_fp` / `durable_fp` values are never hashed.
- `[state.rs:State::observe]`: Runs per-replica checks (`crate::invariants::check_replica`), protocol history invariants G1/G3/G4/G5 (`History::observe_replica_cow`), and durable custody checks G6a/G6b (`Custody::check_decided`) after each transition.
- `[state.rs:State::drain]`: Enforces strict per-node commit slot ordering (`slot.0 == n.next_commit`), ledger agreement and validity (`Ledger::commit`, `Ledger::acknowledged`), read-barrier linearizability (`slot.0 >= covers && n.next_commit > slot.0`), rival reconfiguration exclusivity and single-epoch-per-start-slot (`Epochs`), and rejects unexpected `Action::Dropped`.
- `[steps.rs:State::steps]`: Preserves FIFO per-node persist completion order (`persist_seen` bitmask) and accounts crashes against `self.crashes` independently of `self.deviations`.
- `[steps.rs:State::apply]`, `[mod.rs:check]`: Fails on timer storms (`d <= n.now && n.replica.fingerprint() == before`), unfinished client operations on idle states (`idle && !state.served()`), or liveness failures in `settle(state, SETTLE_STEPS)` at `cfg.max_depth`.

## Side Effects
- `[mod.rs:check]`, `[steps.rs:replay]`: Reads `QPX_MODEL_REPLAY` environment variable when `settle` fails at `max_depth` and writes step-by-step event diagnostics to `stderr`.
- `[state.rs:State]`: Clones copy-on-write `Arc` state (`nodes`, `history`, `custody`, `ledger`, `required`) per explored schedule branch; simulates in-memory message loss/duplication/reordering, partitions, torn disk writes, crashes/restarts, and out-of-band snapshots.

## Verification
- Run: `cargo test -p quepaxa-sim`
