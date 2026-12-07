# custody

## Overview
Timed fetch scheduling, rule-R request parking, staged forward expiry, data wakeup dispatch, and `Replica` custody wiring for `crates/quepaxa/src/replica/custody.rs`.

## Interface
- `[fetch.rs:FetchTiming]`, `[fetch.rs:ReadyForward]`, `[fetch.rs:DataWakeups]`, `[fetch.rs:RetryOutcome]`: `pub(in crate::replica)` structs carrying fetch timing configuration, ready forwards, data wakeup actions, and initial/retry fetch batches.
- `[fetch.rs:ForwardStage]`: `pub(super)` enum (`New`, `Refreshed`, `Dropped`) returned when staging an inbound forward awaiting `Data`.
- `[fetch.rs:Custody::fetch_refs_after]`, `[fetch.rs:Custody::park_request]`, `[fetch.rs:Custody::stage_forward]`, `[fetch.rs:Custody::on_data]`, `[fetch.rs:Custody::reconcile_refs]`, `[fetch.rs:Custody::retry_fetches]`, `[fetch.rs:Custody::earliest_deadline]`: `pub(super)` methods scheduling fetches, parking rule-R requests, managing staged forwards, and resolving waiters when data arrives.
- `[fetch.rs:Custody::check_fetch_slots]`: `pub(in crate::replica)` invariant checker (`#[cfg(any(test, feature = "model"))]`) validating `Q1`.
- `[replica.rs:Replica::fetch_grace]`, `[replica.rs:Replica::disseminate_chunk]`, `[replica.rs:Replica::pin_and_write_ref_list]`, `[replica.rs:Replica::park_request]`, `[replica.rs:Replica::fetch_refs]`, `[replica.rs:Replica::fetch_refs_after]`, `[replica.rs:Replica::stage_forward]`, `[replica.rs:Replica::on_data]`, `[replica.rs:Replica::on_fetch]`, `[replica.rs:Replica::on_entries]`, `[replica.rs:Replica::retry_fetches]`, `[replica.rs:Replica::earliest_fetch]`, `[replica.rs:Replica::advance_held]`, `[replica.rs:Replica::raise_floor_content]`: `pub(in crate::replica)` methods connecting `Custody` to `Replica` message, durable-gate, and timer handling.
- `[replica.rs:Replica::check_fetch_slots]`: `pub(in crate::replica)` wrapper (`#[cfg(any(test, feature = "model"))]`) delegating to `Custody::check_fetch_slots`.

## Invariants
- `[fetch.rs:Custody::on_data]`: Rejects `id.seq == u64::MAX`, verifies `bytes.len()` and `crc32c(&bytes)` against any matching `InFlightFetch`, and moves any `missing_log` slot with a CRC/length mismatch into `mismatched_log`.
- `[fetch.rs:Custody::park_request]`: Never overwrites a parked request at `(slot, from)` with a lower `step < old.step` and reconciles old reference leases on replacement.
- `[fetch.rs:Custody::stage_forward]`: Enforces `pending_forwards.len() < cap` for new forwards (`ForwardStage::Dropped` otherwise) and keeps all `Piece::Ref` ids pinned while staged.
- `[fetch.rs:Custody::retry_fetches]`: Drops fetches whose waiter slot fell below `floor`, whose bytes are already in `store`, or that lack an active waiter in `needed_data_slots()`, and caps exponential retry backoff (`interval << next.min(3)`) at `hedge_max.max(interval)`.
- `[fetch.rs:Custody::check_fetch_slots]`: Enforces `Q1` (`f.slot.0 <= MAX_SLOT` and every `pending_forwards` reference satisfies `needed.get(&r.id).copied() == self.active_waiter_slot(r.id)` with `expected.is_some()`, mapping to `Some(s)` where `s <= MAX_SLOT` if another waiter also awaits it at an earlier slot).
- `[replica.rs:Replica::on_entries]`: Stages `content` entries only when byte length and `crc32c` match the proposal's `Ref`.

## Side Effects
- `[fetch.rs:Custody::on_data]`, `[fetch.rs:Custody::retry_fetches]`, `[fetch.rs:Custody::stage_forward]`, `[fetch.rs:Custody::park_request]`: Mutate `Custody` store retention, in-flight fetch maps, parked requests, pending forwards, and `missing_log`/`mismatched_log`.
- `[replica.rs:Replica::pin_and_write_ref_list]`, `[replica.rs:Replica::on_data]`: Emit `Record::Data` frames to `Replica.gate`.
- `[replica.rs:Replica::disseminate_chunk]`, `[replica.rs:Replica::on_fetch]`, `[replica.rs:Replica::on_entries]`, `[replica.rs:Replica::retry_fetches]`: Broadcast `Body::Data`, send `Body::Fetch` / `Body::Compacted` / `Body::CatchUp`, increment `Replica.metrics`, and drive `entries`, `log_state`, and `catch_up` transitions.

## Verification
- Run: `cargo test -p quepaxa`
