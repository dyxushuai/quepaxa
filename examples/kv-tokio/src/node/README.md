# node

## Overview
Submodules of `crate::node` (`../node.rs`) implementing the wakeable bounded event inbox (`inbox.rs`) and snapshot fetch/save coordination (`snapshots.rs`) for the single-group replica event loop.

## Interface
- `inbox`: `GROUP` (512), `Received` (`Events`, `Timeout`, `Closed`), and `Inbox` (`new`, `recv`) `[inbox.rs:Inbox]`.
- `snapshots`: `Snapshots` (`new`, `own_bytes`, `mark_restored`, `should_request`, `expects_from`, `mark_installed`, `save_installed`, `finish_save`, `record_saved_if_newest`, `maybe_take`) `[snapshots.rs:Snapshots]`.

## Invariants
- `Inbox::recv` drains up to `GROUP + 1` queued events per wake so bounded channel slots release together, and sleeps on a `Mutex`/`Condvar` `Bell` (never thread parking, keeping `shuttle` schedule exploration free of spurious-wakeup loops) without spinning `[inbox.rs:Inbox::recv]`, `[inbox.rs:Bell]`.
- `Snapshots::should_request` enforces `SNAPSHOT_REQUEST_COOLDOWN` (2 s) so concurrent `Action::SnapshotNeeded` events do not flip the expected peer sender mid-transfer; `expects_from` accepts snapshots only from that recorded peer `[snapshots.rs:Snapshots::should_request]`, `[snapshots.rs:Snapshots::expects_from]`.
- `Snapshots::maybe_take` allows at most one background snapshot save in flight (`SnapshotSave::Idle` -> `Saving`) when `applied > 0` and `applied >= last + every`, and `record_saved_if_newest` never replaces a newer snapshot with an older one `[snapshots.rs:Snapshots::maybe_take]`, `[snapshots.rs:Snapshots::record_saved_if_newest]`.

## Side Effects
- Synchronization: `Inbox::recv` blocks the calling event-loop thread via `Condvar::wait` / `wait_timeout` `[inbox.rs:Bell::wait]`.
- Disk I/O: `Snapshots::save_installed` writes and fsyncs `snapshot.bin` via `SnapshotWriter::save` `[snapshots.rs:Snapshots::save_installed]`.

## Verification
- Run: `cargo test -p kv-tokio`
