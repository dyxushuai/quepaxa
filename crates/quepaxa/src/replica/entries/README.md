# entries

## Overview
Batch packing, entry hand-back transitions, and entry-ownership invariant verification (`E1`, `E2`, `E4`, `E5`, `E6`, `L1`, `Q1`, `Q2`) for `crates/quepaxa/src/replica/entries.rs`.

## Interface
- `[back.rs:Entries::lost_slot_kept]`, `[back.rs:Entries::lost_slot]`, `[back.rs:Entries::lost_lead]`, `[back.rs:Entries::leave_epoch]`, `[back.rs:Entries::step_aside]`, `[back.rs:Entries::suspect]`, `[back.rs:Entries::late]`, `[back.rs:Entries::installed_snapshot]`, `[back.rs:Entries::fence]`, `[back.rs:Entries::unslot]`: `pub(in crate::replica)` / `pub(super)` (`unslot`) methods returning uncommitted entries on slot loss, leadership change, step-aside, suspicion, hedging, snapshot installation, or fencing.
- `[batches.rs:Entries::contains_ref]`, `[batches.rs:Entries::waiting]`, `[batches.rs:Entries::batch_key]`, `[batches.rs:Entries::batch_value]`, `[batches.rs:Entries::prune]`, `[batches.rs:Entries::cut]`, `[batches.rs:Entries::new_batch]`, `[batches.rs:Entries::start]`, `[batches.rs:Entries::applied]`, `[batches.rs:Entries::dedup_grew]`, `[batches.rs:Entries::remove_batch]`: `pub(in crate::replica)` / `pub(super)` (`remove_batch`) local-batch construction, slot tracking, dead-batch pruning, and query methods (`batch_count` under `#[cfg(feature = "model")]`).
- `[checks.rs:Replica::check_entries]`, `[checks.rs:Replica::check_fetch_and_tuner]`: `#[cfg(any(test, feature = "model"))]` (`mod checks`) `#[doc(hidden)] pub` boundary invariant verifiers on `Replica`.
- `[checks.rs:Entries::check]`: `#[cfg(any(test, feature = "model"))]` `pub(in crate::replica)` invariant verifier checking `E1`, `E2`, `E4`, and `E5`.
- `[checks.rs:Probes]`, `[checks.rs:Replica::probe_entries]`, `[checks.rs:Replica::probe_released]`, `[checks.rs:Replica::entry_probes]`: `#[cfg(feature = "model")]` diagnostic counters (`d1`, `d2_own`, `d2_foreign`, `d2_restarts`, `d3`, `d4`) excluded from `Entries` state hashing.

## Invariants
- `[checks.rs:Entries::check]`: Enforces `E1` (every awaited own entry sits at its recorded `At` location, never in a `handed` batch, and holds at most one unslotted copy unless `copied == true`), `E2` (own entries enter/leave only via `Left` and none remain awaited once in `dedup`), `E4` (`unslotted`, `foreign`, `changes`, `prune_due`, and `forwarded_by_time` match container contents), and `E5` (non-direct replicas do not hold `pending` entries unless `may_hold_pending` is true).
- `[checks.rs:Replica::check_entries]`: Enforces `E6` (every slotted `LocalBatch` has a matching proposer or an unapplied decided entry in that slot), `L1` (`emitted <= held` unless `custody.has_mismatched_log()`), `LogState::check_invariants`, and `Watch::check_invariants`.
- `[checks.rs:Replica::check_fetch_and_tuner]`: Enforces `Q1` (`check_fetch_slots`) and `Q2` (`tuner.check_invariants`).
- `[back.rs:Entries::lost_slot]`, `[back.rs:Entries::unslot]`: A `handed` batch never re-queues foreign entries on slot loss (`#187 D2`), and removing a batch's slot marks own entries `copied` if their `At` is no longer `At::Batched { seq }`.
- `[batches.rs:Entries::cut]`: Drains `relayed` before `pending` (reading `pending` only when `lead` is true) and skips deduped entries and committed references.

## Side Effects
- `[back.rs:Entries::fence]`, `[back.rs:Entries::step_aside]`, `[back.rs:Entries::suspect]`, `[back.rs:Entries::late]`, `[batches.rs:Entries::cut]`, `[batches.rs:Entries::prune]`: Mutate `Entries` queues (`pending`, `relayed`, `forwarded`, `forwarded_by_time`), `batches`, `own`, `unslotted`, and maintenance counters (`foreign`, `changes`, `prune_due`).
- `[checks.rs:Replica::probe_entries]`, `[checks.rs:Replica::probe_released]`: Mutate `Entries.probes` counters under `feature = "model"`.

## Verification
- Run: `cargo test -p quepaxa`
