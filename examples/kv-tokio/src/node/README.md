# node

## Overview
Submodules of `crate::node` (`../node.rs`) implementing the wakeable bounded event inbox (`inbox.rs`) and snapshot fetch/save coordination (`snapshots.rs`) for the single-group replica event loop.

## Interface
- `inbox`: `GROUP` (512), `Received` (`Events`, `Timeout`, `Closed`), and `Inbox` (`new`, `recv`) `[inbox.rs:Inbox]`.
- `snapshots`: `Snapshots` (`new`, `writer`, `send_to`, `mark_restored`, `should_request`, `expects_from`, `mark_installed`, `accept_chunk`, `save_installed`, `finish_save`, `record_saved_if_newest`, `maybe_take`, `set_every`, `own_through`) `[snapshots.rs:Snapshots]`.

## Invariants
- `Inbox::recv` drains up to `GROUP + 1` queued events per wake so bounded channel slots release together, and sleeps on a `Mutex`/`Condvar` `Bell` (never thread parking, keeping `shuttle` schedule exploration free of spurious-wakeup loops) without spinning `[inbox.rs:Inbox::recv]`, `[inbox.rs:Bell]`.
- `Snapshots::should_request` enforces `SNAPSHOT_REQUEST_COOLDOWN` (2 s) so concurrent `Action::SnapshotNeeded` events do not flip the expected peer sender mid-transfer; `expects_from` accepts snapshots only from that recorded peer, and `accept_chunk` bounds single-group reassembly to `MAX_SINGLE_REASSEMBLY` (512 MiB) `[snapshots.rs:Snapshots::should_request]`, `[snapshots.rs:Snapshots::expects_from]`, `[snapshots.rs:Snapshots::accept_chunk]`.
- `Snapshots::maybe_take` allows at most one background snapshot save in flight (`SnapshotSave::Idle` -> `Saving`) when `every > 0`, `applied > 0`, and `applied >= last.saturating_add(every)`, and `save_installed` / `record_saved_if_newest` never replace a newer snapshot with an older one `[snapshots.rs:Snapshots::maybe_take]`, `[snapshots.rs:Snapshots::save_installed]`.

## Side Effects
- Synchronization: `Inbox::recv` blocks the calling event-loop thread via `Condvar::wait` / `wait_timeout` `[inbox.rs:Bell::wait]`.
- Disk I/O: `Snapshots::save_installed` writes and fsyncs `snapshot.bin` via `SnapshotWriter::save` `[snapshots.rs:Snapshots::save_installed]`.

## Verification
- Run: `cargo test -p kv-tokio`
