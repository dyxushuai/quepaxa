# wal

## Overview
Shared segmented group-commit write-ahead log (`WalEngine`, `WalWriter`) coalescing `PersistBatch` writes from multiple exclusive `MultiShard` worker threads into single `pwritev` + `fdatasync` or Linux `io_uring` linked write/fsync transactions with segment rotation and live-group GC relocation.

## Interface
- `mod`: `WalEngine` (`open`, `open_with_backend`, `submit_batch`, `mark_group_removed`, `metrics`, `shutdown`) and re-exports (`WalRecovery`, `AutoWalBackend`, `WalBackend`, `WalConfig`, `WalMetrics`, `WalWriter`) `[mod.rs:WalEngine]`.
- `format`: Constants (`WAL_MAGIC`, `WAL_VERSION`, `BATCH_HEADER_LEN = 40`, `GROUP_SUBHEADER_LEN = 24`, `SECTOR_SIZE = 512`, `FLAG_RELOCATION`, `FLAG_INTERNAL`), `segment_file_name`, `parse_segment_seq`, `BatchGroupRef`, `EncodedBatch` (`encode`, `aligned_len`, `io_slices`), `WalRecovery`, and `recover_dir` `[format.rs:EncodedBatch]`, `[format.rs:recover_dir]`.
- `writer`: `WalConfig` (`new`), `WalMetrics`, and `WalWriter` (`open_with_backend`, `write_coalesced`, `mark_group_removed`, `maybe_gc`, `metrics`) `[writer.rs:WalWriter]`, `[writer.rs:WalConfig]`.
- `vectored`: `BackendStats`, `WalBackend` trait (`name`, `register_segment`, `write_batch_and_sync`, `stats`), `VectoredSyncBackend` (`new`), and `write_zeros_at` `[vectored.rs:WalBackend]`, `[vectored.rs:VectoredSyncBackend]`.
- `uring`: `AutoWalBackend` (`open`, `open_with_probe_error`, `is_io_uring`) and (on Linux with `io-uring` feature) `IoUringBackend` (`new`, `new_with_probe_error`) `[uring.rs:AutoWalBackend]`, `[uring.rs:IoUringBackend]`.

## Invariants
- `EncodedBatch::encode` formats 40-byte `QWAL` v1 headers + 24-byte per-group subheaders + length-prefixed frames with separate header and payload CRC-32C checksums, zero-padded to 512-byte `SECTOR_SIZE` boundaries `[format.rs:EncodedBatch::encode]`.
- `recover_dir` replays `wal-<seq:016>.seg` in sequence order, stops cleanly at pre-allocated zeros or torn tails, wipes dirty tail bytes via `write_zeros_at` on reopen, and fails with `InvalidData` on mid-log corruption `[format.rs:scan_segment_bytes]`, `[writer.rs:WalWriter::open_with_backend]`.
- `WalWriter::maybe_gc` enforces `gc_segment_threshold` by relocating pinned live groups from the oldest segment (`FLAG_RELOCATION`, `replace = true`) into the head segment before unlinking the old segment `[writer.rs:WalWriter::maybe_gc]`, `[writer.rs:WalWriter::relocate_pinned_groups]`.
- `WalEngine::submit_batch` enforces `max_unwritten_bytes` backpressure and permanently fences (`st.failed = true`) all callers and remaining queued batches/removals on any I/O failure `[mod.rs:WalEngine::submit_batch]`, `[mod.rs:fail_remaining]`.
- `AutoWalBackend::open_with_probe_error` falls back to `VectoredSyncBackend` on any `Err(_)` from `IoUringBackend::new_with_probe_error`, while `register_segment` and `write_batch_and_sync` permanently fall back specifically on `is_uring_unavailable` (`EPERM`, `ENOSYS`, `EOPNOTSUPP`, or `EINVAL`) `[uring.rs:AutoWalBackend::open_with_probe_error]`, `[uring.rs:AutoWalBackend::register_segment]`, `[uring.rs:AutoWalBackend::write_batch_and_sync]`.

## Side Effects
- Thread: `WalEngine::open` spawns a dedicated group-commit writer OS thread joined on `shutdown()` or `WorkerGuard::drop` `[mod.rs:WalEngine::open_with_backend]`.
- Disk & Syscalls: Pre-allocates (`set_len` + `sync_all`), writes (`pwritev` or `io_uring` `WriteFixed` + `IOSQE_IO_LINK` `Fsync(DATASYNC)`), zeroes torn tails, and unlinks GC'd `wal-<seq:016>.seg` files with `sync_dir` `[writer.rs:WalWriter]`, `[vectored.rs:VectoredSyncBackend]`, `[uring.rs:IoUringBackend]`.

## Verification
- Run: `cargo test -p kv-tokio`
