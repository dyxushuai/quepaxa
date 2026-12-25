# Unsafe code and FFI verification audit (#161, #297)

Date: 2026-12-07
Scope: Entire workspace (`crates/quepaxa`, `crates/quepaxa-sim`, `crates/quepaxa-multi`, `crates/quepaxa-ffi`, `examples/kv-tokio`).

## Unsafe inventory

- [`crates/quepaxa/src`](../../crates/quepaxa/src/crc.rs). All `unsafe` in the core crate lives in [`crc.rs`](../../crates/quepaxa/src/crc.rs) for hardware CRC-32C acceleration (#278).
  - `has_sse42()` queries CPUID leaf 0 and leaf 1 (`__cpuid`, checking leaf 0 `eax >= 1` and leaf 1 `ecx` bit 20 for SSE4.2) and caches the result in a `Relaxed` `AtomicU8` for `#![no_std]` idempotent initialization.
  - `crc32c_sse42_append2` (`#[target_feature(enable = "sse4.2")]`) and `crc32c_aarch64_append2` (`#[target_feature(enable = "crc")]`) read `&[u8]` slices via `as_chunks::<8>()`. Callers guard every call behind static `target_feature` cfg gates or `has_sse42()`.
  - Under `miri`, or on targets without static `crc` on aarch64 or SSE4.2 on x86_64, `crc32c_append2` falls back to safe slicing-by-8 software (`sw::crc32c_sw_append2`).
- `crates/quepaxa-sim/src`. **0** `unsafe` blocks or functions.
- `crates/quepaxa-multi/src`. **0** `unsafe` blocks or functions.
- [`crates/quepaxa-ffi/src`](../../crates/quepaxa-ffi/src/lib.rs). FFI `unsafe` lives across [`lib.rs`](../../crates/quepaxa-ffi/src/lib.rs), [`handle.rs`](../../crates/quepaxa-ffi/src/handle.rs), [`actions.rs`](../../crates/quepaxa-ffi/src/actions.rs), [`config.rs`](../../crates/quepaxa-ffi/src/config.rs), [`ops.rs`](../../crates/quepaxa-ffi/src/ops.rs), and [`query.rs`](../../crates/quepaxa-ffi/src/query.rs). [`status.rs`](../../crates/quepaxa-ffi/src/status.rs) has **0** `unsafe` blocks or functions. The crate exports **43** `extern "C"` symbols listed in [`symbols.txt`](../../crates/quepaxa-ffi/symbols.txt) at ABI `2.0`.
  - ABI `2.0` `qpx_replica { busy: AtomicBool, inner: UnsafeCell<ReplicaInner> }` busy-guard `unsafe` sites in [`handle.rs`](../../crates/quepaxa-ffi/src/handle.rs):
    - `with_inner` forms a shared `unsafe { &*h }` only after `valid_mut(h)` and acquires `handle.busy` (`compare_exchange(false, true, Acquire, Relaxed)`), avoiding any `&mut` alias under Stacked Borrows and returning `QPX_ERR_CONCURRENT_CALL` on concurrent calls; `BusyGuard` releases `busy` (`Release`) on drop (including unwinds).
    - `with_inner` forms `unsafe { &mut *handle.inner.get() }` only after `busy` transitioned `false -> true` with `Acquire`, granting exclusive access to `ReplicaInner` until `BusyGuard` drops.
    - `qpx_replica_free` (under `#[cfg(debug_assertions)]`) reads `unsafe { &*h }.busy.load(Ordering::Acquire)` and asserts `!busy` before reclaiming ownership via `unsafe { Box::from_raw(h) }`.
- `examples/kv-tokio/src`. **7** `unsafe` blocks across three files, all isolated to OS and syscall boundaries.
  - [`examples/kv-tokio/src/wal/uring.rs`](../../examples/kv-tokio/src/wal/uring.rs) (`linux_uring::IoUringBackend`, 3 `unsafe` blocks).
    - `ring.submitter().register_buffers(&iovecs)` in `new_with_probe_error` registers `POOL_SLOTS` (8) heap-allocated `Box<[u8]>` buffers of `BUF_SIZE` (64 KiB) with stable addresses. Struct field order places `ring` before `buffers`, and `Drop` unregisters registered files and buffers before `buffers` drops.
    - `sq.push(&entry)` (`opcode::WriteFixed`) in `submit_chunk` checks submission queue capacity (`sqe_count`) beforehand, targets registered `Fixed(0)` and fixed buffer `idx`, and waits for all `sqe_count` CQEs before returning. If reaping fails before all CQEs complete, `self.poisoned = true` prevents further reuse of `self.buffers`.
    - `sq.push(&fsync)` (`opcode::Fsync` with `DATASYNC`) in `submit_chunk` references registered `Fixed(0)` while `write_batch_and_sync` borrows `&File` and waits for all `sqe_count` CQEs.
  - [`examples/kv-tokio/src/wal/vectored.rs`](../../examples/kv-tokio/src/wal/vectored.rs) (`pwritev_all`, 2 `unsafe` blocks).
    - `libc::pwritev(fd, chunk.as_ptr(), chunk_len as libc::c_int, off)` passes the raw descriptor of a borrowed `&File`, `libc::iovec` slices derived from live `&IoSlice<'_>` elements, `chunk_len <= MAX_IOV` (`1024`), and an offset range-checked with `libc::off_t::try_from(offset)`.
    - `cursor[0].iov_base.cast::<u8>().add(advanced)` runs only when `advanced < cursor[0].iov_len`, keeping pointer arithmetic within the same borrowed byte slice.
  - [`examples/kv-tokio/src/redline.rs`](../../examples/kv-tokio/src/redline.rs) (`cpu_time_us`, 2 `unsafe` blocks).
    - `libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr())` passes a valid stack `MaybeUninit<libc::rusage>` pointer with `RUSAGE_SELF`.
    - `usage.assume_init()` runs only after `getrusage` returns `0`.

Workspace lints in [`Cargo.toml`](../../Cargo.toml) enforce `unsafe_op_in_unsafe_fn = "deny"` and `clippy::undocumented_unsafe_blocks = "warn"`. [`crates/quepaxa-ffi/src/lib.rs`](../../crates/quepaxa-ffi/src/lib.rs) enforces `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]`.

## Findings and resolutions

| # | Severity | Location | Finding | Resolution |
|---|---|---|---|---|
| 1 | High (UB) | `lib.rs` / `handle.rs`: `bytes_from`, `ids_from`, `qpx_replica_new` | `slice::from_raw_parts` was called without checking `len * size_of::<T>() <= isize::MAX` or pointer alignment for `u32` and `qpx_bytes`. Passing an overflowing `len` or misaligned pointer triggered UB before reading memory. | Added `valid_const` / `valid_mut` (non-null plus `is_aligned()`) and `max_slice_len::<T>()` guards returning `QPX_ERR_INVALID_ARGUMENT`. |
| 2 | High (UB) | `lib.rs`, `handle.rs`, `config.rs`, `actions.rs`, `ops.rs`, `query.rs` | Typed out-pointers (`*mut u64`, `*mut u32`, `*mut usize`, `*mut qpx_action`, `*mut qpx_bytes`, `*mut qpx_entry`, `*mut *mut qpx_*`) and handle pointers checked only `.is_null()`, not `.is_aligned()`, before `as_mut`, `as_ref`, or `write`. | Checked `valid_mut` and `valid_const` across all exported entry points. |
| 3 | High (UB) | `ops.rs`: `copy_out_bytes` (`qpx_core_state`) | `ptr::copy_nonoverlapping(state.as_ptr(), buf, state.len())` ran unconditionally; an empty source with `(NULL, 0)` (permitted by the safety contract) triggers UB in Rust even with count 0. | Guarded copy with `if !src.is_empty()`. |
| 4 | Medium (UB on unwind) | `handle.rs`, `config.rs`, `ops.rs`, `query.rs` | Config, error, and free entry points and pre-`mutate` `bytes_from` / `ids_from` calls executed outside `catch_unwind`. | Wrapped config/error/free entry points in `catch_unwind` (`ffi_guard`) and routed mutating input parsing through `mutate_with` inside `with`, clearing `LAST_ERROR` first, rejecting invalid/poisoned/undrained handles before copying, and poisoning the handle on parse panic. Validated `out_id` before entering `mutate_with`. |
| 5 | Medium (ABI) | `lib.rs`: `QPX_ABI_VERSION_MINOR` | `QPX_CONFIG_TUNE_IN_FLIGHT_SLOTS`, `QPX_METRIC_IN_FLIGHT_SLOTS`, and `QPX_METRIC_PIPELINE_ADJUSTMENTS` were documented as ABI `0.12` while `QPX_ABI_VERSION_MINOR` stayed `11`. | Bumped `QPX_ABI_VERSION_MINOR` and regenerated [`include/quepaxa.h`](../../crates/quepaxa-ffi/include/quepaxa.h) (now at ABI `1.2`). |
| 6 | Low (C UB hygiene) | `lib.rs`: `qpx_bytes::of` | Empty slices exposed Rust's dangling non-null pointer (`0x1`) instead of `NULL`, whereas C99/C11 forbids invalid non-null pointers in `memcpy(dst, ptr, 0)`. | Return `qpx_bytes::EMPTY` (`ptr: null()`, `len: 0`) when `b.is_empty()`. |
| 7 | Low (invariant) | `handle.rs`: `qpx_replica_new` | Initialized `drained: false` unconditionally instead of `h.drained = h.queue.is_empty()` after `h.pull()`, diverging from `mutate()`. | Set `h.drained = h.queue.is_empty()` after `h.pull()`. |
| 8 | Low (C string) | `lib.rs`: `set_last_error` | Did not strip interior NUL bytes; an embedded `\0` caused `out_len` in `qpx_last_error` to disagree with `strlen(buf) + 1`. | Strip interior `\0` in `set_last_error`. |
| 9 | Low (docs) | `config.rs`: `QPX_CONFIG_INLINE_BATCH_BYTES` | Header doc still claimed `default u32::MAX off` after v0.8.0 changed the default to `1024`. | Updated doc comment and regenerated [`include/quepaxa.h`](../../crates/quepaxa-ffi/include/quepaxa.h). |
| 10 | Medium (test gap) | [`tests/c_abi.rs`](../../crates/quepaxa-ffi/tests/c_abi.rs), [`examples/smoke.c`](../../crates/quepaxa-ffi/examples/smoke.c) | `qpx_install_snapshot` had no FFI integration, Miri, or C smoke test coverage across the C ABI boundary. | Added Miri-safe `qpx_install_snapshot` tests in `tests/c_abi.rs` (3-node adoption on a lagging replica, `QPX_PERSIST_REPLACE` drain, `qpx_commit_index` advancement, continued commits, stale `QPX_IGNORED`, null/misaligned handle, null `state` with `len > 0`, `usize::MAX` length, corrupt/empty/mismatched `state` with `qpx_last_error`, and `QPX_ERR_NOT_DRAINED`) and added `qpx_core_state` + `qpx_commit_index` + `qpx_install_snapshot` checks to `examples/smoke.c`. |

## Verified non-issues

- **Borrowed pointer lifetime**. `qpx_poll` and `qpx_action_*` borrow from `h.current` (`Option<Action>`). `h.current` is cleared on the next `qpx_poll` or any `mutate()` call, matching the documented "valid until the next call on that handle" rule.
- **Thread safety**. `qpx_replica` is `Send` and `!Sync`, using `AtomicBool` (`busy`) + `UnsafeCell<ReplicaInner>` to reject overlapping calls with `QPX_ERR_CONCURRENT_CALL` rather than causing data-race UB, and `LAST_ERROR` is thread-local (`try_with` guards against TLS destructor teardown). `c_abi.rs` verifies cross-thread move, concurrent independent handles, and per-thread `LAST_ERROR` isolation under Miri; [`tests/abi_freeze.rs`](../../crates/quepaxa-ffi/tests/abi_freeze.rs) exercises the `QPX_ERR_CONCURRENT_CALL` concurrent-call guard.
- **Static status strings**. `qpx_status_str` returns pointers to `'static` NUL-terminated byte literals for every status code including unknown values.
- **Exported symbol parity & ABI freeze**. All 43 `extern "C"` functions in `crates/quepaxa-ffi/src` match [`crates/quepaxa-ffi/symbols.txt`](../../crates/quepaxa-ffi/symbols.txt) (ABI `2.0`) with no unintended exports, and [`tests/abi_freeze.rs`](../../crates/quepaxa-ffi/tests/abi_freeze.rs) verifies ABI `2.0` Rust and C11 `_Static_assert` struct layouts, constants, and contract behavior.
- **Core CRC-32C safety and equivalence**. `crc::tests` in [`crates/quepaxa/src/crc.rs`](../../crates/quepaxa/src/crc.rs) covers RFC 3720 test vectors, boundary lengths `0..=33` across unaligned offsets `0..=7`, and randomized multi-KiB hardware-vs-software equivalence.

## Verification

- `cargo clippy -p quepaxa-ffi --all-targets -- -D warnings`.
- `cargo nextest run -p quepaxa-ffi`.
- `cargo +nightly miri test -p quepaxa-ffi` (3 unit tests and all 27 `c_abi` integration tests, including `install_snapshot_adopts_on_lagging_replica_and_continues_committing` and `install_snapshot_rejects_invalid_arguments_and_corrupt_state`).
- `cargo build --release -p quepaxa-ffi` and `cc -std=c11 -Wall -Wextra -Werror -fsanitize=address,undefined -I crates/quepaxa-ffi/include crates/quepaxa-ffi/examples/smoke.c target/release/libquepaxa_ffi.a -lpthread -ldl -lm`.
- `cargo nextest run -p quepaxa --test architecture markdown_local_links_resolve`.
