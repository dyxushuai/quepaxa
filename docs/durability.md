# Durability and WAL runbook

This runbook summarizes the deployment, WAL, and recovery requirements across `quepaxa`, `quepaxa-multi`, and the `examples/kv-tokio` reference host. For the core sans-IO storage contract, see [`crates/quepaxa/docs/durability.md`](../crates/quepaxa/docs/durability.md) and [ADR 0002](adr/0002-persist-before-send.md).

## Bootstrap vs. restart (anti-amnesia)

- **Initial cluster genesis:** Call `Replica::bootstrap(cfg, now)` (`QPX_CONFIG_BOOTSTRAP=1` with `n_records == 0` in C FFI, or `--bootstrap` on an empty `--data` directory in `kv-tokio`).
- **Crash recovery / restart:** Call `Replica::new(cfg, records, now)` (`QPX_CONFIG_BOOTSTRAP=0` with `n_records > 0` in C FFI, or omit `--bootstrap` in `kv-tokio`). Starting with empty durable storage rejects with `InvalidConfig` to prevent silent amnesia restarts; conversely, `--bootstrap` and `QPX_CONFIG_BOOTSTRAP=1` reject non-empty storage so a stale genesis flag cannot mask existing records.
- **Lost disk recovery:** Never reuse an existing `NodeId` on an empty disk. Provision a new `NodeId`, remove the dead member, and join the replacement via `Replica::propose_reconfiguration`.

## Scheme A strict per-group FIFO persist acks (`quepaxa-multi`)

`MultiShard` enforces Scheme A strict per-group FIFO persist acknowledgements with no reorder window (see [`crates/quepaxa-multi/docs/driving.md`](../crates/quepaxa-multi/docs/driving.md)):

- Each `GroupSlot` tracks a contiguous `next_persist_id` starting at `0` (matching core `Gate`).
- `MultiShard::handle_persisted(now, batch_id)` validates every live, unfenced group entry in `batch_id` before consuming the batch; an out-of-order completion returns `Err(MultiError::OutOfOrderPersist { .. })` without advancing state or releasing `then` frames.
- On `WalEngine` / disk write or `fsync` error, call `MultiShard::handle_storage_failed` (or `Replica::handle(now, Input::StorageFailed(id))`) so affected replicas fence immediately.

## `QWAL` v1 segments, GC, and `tombstones.bin` (`examples/kv-tokio`)

Multi-group hosts persist coalesced `PersistBatch` writes in `wal-<seq:016>.seg` (`QWAL` v1) alongside an atomic `tombstones.bin` (`QTMB` v1) store (layouts in [`docs/formats.md`](formats.md)):

- **Backend selection:** When built with the optional `io-uring` Cargo feature (off by default), `AutoWalBackend` probes Linux `io_uring` (`IoUringBackend`) and falls back to `VectoredSyncBackend` (`write_vectored` + `fdatasync`) on probe failure or runtime `EPERM`, `ENOSYS`, `EOPNOTSUPP`, or `EINVAL`.
- **Segment GC and tombstones:** Before unlinking an old segment exceeding `gc_segment_threshold`, `WalWriter` relocates live pinned group records in chunked relocation batches and updates `tombstones.bin` atomically (`tombstones.tmp` + `sync_all` + `rename` + `sync_dir`). Retired groups reject subsequent non-removal WAL writes so deleted groups never resurrect.
- **Torn-tail recovery:** Only the active tail segment (`is_tail == true`) tolerates an incomplete or sector-reordered tail when no valid batch follows; any corruption in a sealed non-tail segment or mid-log fails startup with `InvalidData`.
- **GC error isolation:** A failed background `maybe_gc()` never suppresses positive acks for already-synced `PersistBatch` entries.

## 1.0 format compatibility policy

Pre-1.0 versions (`<= 1.0.0-rc.2`) broke binary formats directly during audit hardening. Starting at `1.0.0`:
- **Wire v5**, **Durable v4**, **CoreState v7**, **QWAL v1**, and **C ABI 1.2** are frozen.
- Additive, backwards-compatible extensions use header extension blocks (`FLAG_HAS_EXT`), non-critical sub-message flags, or minor ABI increments.
