# ADR 0002: Persist-before-send durability gating

Status: Accepted.
Verified by [`verification/verus/gate.rs`](../../verification/verus/gate.rs) and the `proptest` model in [`crates/quepaxa/src/replica/gate.rs`](../../crates/quepaxa/src/replica/gate.rs).
Applies to `crates/quepaxa` (`Gate`), `crates/quepaxa-multi` (`PersistBatch`), `crates/quepaxa-ffi` (`qpx_action_then`), and `examples/kv-tokio` (`Persister` and `WalEngine`).

## Context

QuePaxa's safety invariants (`FR1` to `FR4`) require recorder registers (`Record::Recorder`), incarnation counters (`Record::Incarnation`), leader reservations (`Record::Reservation`), decisions (`Record::Decided`), checkpoints (`Record::Compacted`), and referenced data batches (`Record::Data`) to reach durable storage before any outbound message or internal state transition that depends on them takes effect.

Performing disk I/O inside `Replica` would break the sans-IO design.
On the other hand, emitting `Action::Persist` and `Action::Send` as unrelated actions would force every caller to track write dependencies manually, risking premature sends or unnecessary `fsync` calls on read-only and control traffic.

## Decision

All durable writes, gated outbound frames, and deferred internal effects flow through `Gate<E>` in [`crates/quepaxa/src/replica/gate.rs`](../../crates/quepaxa/src/replica/gate.rs) and the [`Action::Persist`](../../crates/quepaxa/src/api.rs) contract.

1. **Incarnation barrier on startup.** `Gate::new` starts in `IncarnationDurability::Pending` with `Record::Incarnation` buffered. `Gate::ready` stays `false` until the startup persist is acknowledged via `Input::Persisted`, so neither `Gate::send` nor `Gate::send_after_durable` emits network traffic before the new incarnation is durable.
2. **Explicit gating methods on `Gate`.**
   - `Gate::send` emits `Action::Send` immediately once `Gate::ready` is `true`, used for messages that report no unwritten state (`ForwardAck`, `RttProbe`, `RttReply`, and retry probes).
   - `Gate::send_after_durable` emits `Action::Send` immediately when `Gate::idle` is `true` (`ready() && writes.is_empty() && in_flight.is_empty() && gated.is_empty()`), or appends to `gated` otherwise so idle replies cost zero extra disk writes.
   - `Gate::hold` appends an `Outbound` that depends on writes buffered in the current turn.
   - `Gate::after_durable` returns `Some(effect)` immediately when `Gate::idle` is `true`, or queues `effect` (`ReservationDurable`, `DecidedDurable`, `LocalReply`) until preceding writes are durable.
3. **Coalesced flush and strictly increasing `PersistId`s.** At the end of a mutating `Replica` call, `Replica::flush` invokes `Gate::flush`.
   - When `writes` is non-empty, `Gate::flush` emits one `Action::Persist { id, records, then, replace }`, coalescing `gated` into `then` via `coalesce_outbound` strictly inside the durability fence, and pushes an `InFlight` entry with deferred `effects`.
   - When `writes` is empty, `Gate::park` attaches any pending `gated` sends and `effects` to the tail of `in_flight` so replies waiting on an earlier write never issue an empty `Persist`.
4. **In-order durability release.** The caller writes and syncs `records` in order (or atomically replaces prior records when `replace` is `true`), sends `then`, and calls `Replica::handle` with `Input::Persisted(id)`. `Gate::persisted` rejects unissued or already-acknowledged ids with `Error::UnknownPersistId`, updates `Durable { last_acked: id }`, drains all `in_flight` entries with `entry.id <= id`, coalesces and emits any `parked` sends, and returns `effects` in FIFO order.
5. **Permanent fencing on storage error.** On `Input::StorageFailed`, `Gate::fence` clears pending `writes`, `gated` sends, and `effects`, while `Replica::fence` transitions `Replica` to `Phase::Fenced` and emits `Action::Dropped` with `DropReason::Fenced` for outstanding local proposals.

## Host and multi-group integration

- **Host writer pipeline (`examples/kv-tokio/src/node.rs`, `examples/kv-tokio/src/persist.rs`).** `Persister` queues `Action::Persist` items up to the 64 MiB `MAX_UNWRITTEN` limit, submits batches to the dedicated writer thread (`storage::Log::append` or `replace`), releases `then` frames only after `sync_data` (or atomic write-sync-rename-dir-sync) succeeds, and transitions to `WriterPhase::Fenced` on failure.
- **Multi-group coordinator (`crates/quepaxa-multi`).** `MultiShard` coalesces `Action::Persist` items across groups on one shard into a single `PersistBatch` (`MultiAction::Persist(PersistBatch)`) and preserves per-group `then` gating until `MultiShard::handle_persisted` runs.

## Consequences

- No peer message or deferred effect (`ReservationDurable`, `DecidedDurable`, `LocalReply`) overtakes the durable writes it follows, as proved in [`verification/verus/gate.rs`](../../verification/verus/gate.rs).
- Group-commit batching amortizes `fsync` across operations and groups (`148.56x` to `228.40x` commits per `fsync` in `multi-bench`), `Frame` avoids copying large payloads across `records` and `then`, and idle read or control paths perform no disk writes.
- Callers must preserve `Action::Persist` order, never acknowledge `Input::Persisted(id)` before durable sync completes, and never send `then` before durability completes, as specified in [`crates/quepaxa/docs/durability.md`](../../crates/quepaxa/docs/durability.md).
