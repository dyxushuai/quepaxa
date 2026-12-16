# wal

## Overview
Shared segmented group-commit write-ahead log (`WalEngine`, `WalWriter`) coalescing `PersistBatch` writes from multiple exclusive `MultiShard` worker threads into `pwritev` + `fdatasync` or Linux `io_uring` `IOSQE_IO_LINK`-chained `WriteFixed` chunks + direct `sync_data` transactions with pre-zeroed segment rotation and live-group GC relocation.

## Interface
- `mod`: `WalEngine` (`open_recovered`, `submit_batch`, `mark_group_removed`, `metrics`, `shutdown`) and re-exports (`WalRecovery`, `AutoWalBackend`, `WalBackend`, `WalConfig`, `WalMetrics`, `WalWriter`) `[mod.rs:WalEngine]`.
- `format`: Constants (`WAL_MAGIC`, `WAL_VERSION`, `BATCH_HEADER_LEN = 40`, `GROUP_SUBHEADER_LEN = 24`, `SECTOR_SIZE = 512`, `FLAG_RELOCATION`, `FLAG_INTERNAL`, `FLAG_RELOC_PARTIAL`, `WAL_KNOWN_FLAGS`), `segment_file_name`, `parse_segment_seq`, `BatchGroupRef`, `EncodedBatch` (`encode`, `aligned_len`, `io_slices`), and `WalRecovery` `[format.rs:EncodedBatch]`, `[format.rs:WalRecovery]`.
- `fsutil`: Durable directory helpers (`create_dir_durably`, `sync_dir`) `[fsutil.rs:create_dir_durably]`, `[fsutil.rs:sync_dir]`.
- `recovery`: `recover_dir`, `scan_segment_for_groups`, `create_preallocated_segment`, and `cleanup_stale_tmp_files` `[recovery.rs:recover_dir]`, `[recovery.rs:scan_segment_for_groups]`.
- `tombstones`: Atomic `tombstones.bin` (`QTMB` v1) persistence (`load_tombstones`, `save_tombstones`) `[tombstones.rs:load_tombstones]`, `[tombstones.rs:save_tombstones]`.
- `writer`: `WalConfig` (`new`), `WalMetrics`, and `WalWriter` (`open_with_backend_and_recovery`, `batch_has_tombstone`, `note_gc_failure`, `write_coalesced`, `write_coalesced_no_gc`, `mark_group_removed`, `maybe_gc`, `metrics`) `[writer.rs:WalWriter]`, `[writer.rs:WalConfig]`.
- `vectored`: `BackendStats`, `WalBackend` trait (`name`, `register_segment`, `write_batch_and_sync`, `stats`), `VectoredSyncBackend` (`new`), and `write_zeros_at` `[vectored.rs:WalBackend]`, `[vectored.rs:VectoredSyncBackend]`.
- `uring`: `AutoWalBackend` (`open`, `open_with_probe_error`, `is_io_uring`) and (on Linux with `io-uring` feature) `IoUringBackend` (`new_with_probe_error`) `[uring.rs:AutoWalBackend]`, `[uring.rs:IoUringBackend]`.

## Invariants
- `EncodedBatch::encode` formats 40-byte `QWAL` v1 headers + 24-byte per-group subheaders + length-prefixed frames with separate header and payload CRC-32C checksums, zero-padded to 512-byte `SECTOR_SIZE` boundaries `[format.rs:EncodedBatch::encode]`.
- `recover_dir` replays `wal-<seq:016>.seg` in ascending sequence order, tolerates torn tails only in the last segment (`is_tail == true`), wipes dirty tail bytes via `write_zeros_at` on reopen, and fails with `InvalidData` on mid-log or non-tail corruption `[recovery.rs:recover_dir]`, `[format.rs:scan_segment_bytes_with_tail]`.
- `tombstones.bin` (`QTMB` v1) records retired group IDs atomically (`tombstones.tmp` + `sync_all` + `rename` + `sync_dir`), and `WalWriter::write_coalesced_no_gc` rejects non-removal writes for tombstoned groups so deleted groups never resurrect `[tombstones.rs:save_tombstones]`, `[writer.rs:WalWriter::write_coalesced_no_gc]`.
- `WalWriter::maybe_gc` enforces `gc_segment_threshold` by relocating pinned live groups from the oldest segment (splitting oversized groups across `FLAG_RELOC_PARTIAL` chunks) into the head segment before unlinking the old segment; GC errors increment `gc_failures` without failing batch durability acks `[writer.rs:WalWriter::maybe_gc]`, `[writer.rs:WalWriter::note_gc_failure]`.
- `WalEngine::submit_batch` enforces `max_unwritten_bytes` backpressure, tracks persistent `tainted_groups` across drain waves on per-group rejections, and permanently fences (`st.failed = true`) all callers and remaining queued batches/removals on any I/O failure `[mod.rs:WalEngine::submit_batch]`, `[mod.rs:fail_remaining]`.
- `AutoWalBackend::open_with_probe_error` falls back to `VectoredSyncBackend` on any `Err(_)` from `IoUringBackend::new_with_probe_error`, while `register_segment` and `write_batch_and_sync` permanently fall back specifically on `is_uring_unavailable` (`EPERM`, `ENOSYS`, `EOPNOTSUPP`, or `EINVAL`) `[uring.rs:AutoWalBackend::open_with_probe_error]`, `[uring.rs:AutoWalBackend::register_segment]`, `[uring.rs:AutoWalBackend::write_batch_and_sync]`.

## Side Effects
- Thread: `WalEngine` spawns a dedicated group-commit writer OS thread joined on `shutdown()` or `WorkerGuard::drop` `[mod.rs:WalEngine::open_recovered]`.
- Disk & Syscalls: Pre-zeroes segments (`create_preallocated_segment`), writes (`pwritev` or `io_uring` `IOSQE_IO_LINK`-chained `WriteFixed` chunks + direct `sync_data`), zeroes torn tails, updates `tombstones.bin`, and unlinks GC'd `wal-<seq:016>.seg` files with `sync_dir` `[writer.rs:WalWriter]`, `[vectored.rs:VectoredSyncBackend]`, `[uring.rs:IoUringBackend]`.

## Verification
- Run: `cargo test -p kv-tokio`
