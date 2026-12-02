//! Stable C ABI over the [`quepaxa`] consensus core, for C, C++, Go, Swift, Kotlin/JNI,
//! Python (ctypes/cffi) or any language that can call C.
//!
//! The ABI exposes the same sans-IO [`quepaxa::Replica`]: your program feeds it events and
//! carries out the actions it returns. Read [`quepaxa::guide::driving`] for the model; this
//! page covers what is specific to C.
//!
//! # Getting the library
//!
//! - **Prebuilt:** every GitHub release attaches `quepaxa-ffi-<version>-<target>` archives
//!   with `include/quepaxa.h` and the static and shared libraries for Linux (x86_64,
//!   aarch64; glibc 2.28+), macOS (x86_64, arm64), Windows (x64, arm64, MSVC), Android
//!   (`jniLibs` for four ABIs, 16 KB pages) and iOS (an XCFramework).
//! - **From source:** `cargo build --release -p quepaxa-ffi` produces
//!   `libquepaxa_ffi.a` / `.so` / `.dylib` (or `quepaxa_ffi.lib` / `.dll`) in
//!   `target/release`; the header is `crates/quepaxa-ffi/include/quepaxa.h`.
//! - **Linking statically** on Linux also needs `-lpthread -ldl -lm`.
//!
//! # The loop in C
//!
//! ```c
//! #include "quepaxa.h"
//!
//! uint32_t members[3] = {0, 1, 2};
//! uint8_t seed[32];
//! fill_with_csprng(seed, sizeof seed);         /* fresh on every start */
//! qpx_config *cfg;
//! check(qpx_config_new((const uint8_t *)"my-cluster-0001!", 0, members, 3, seed, &cfg));
//! check(qpx_config_set(cfg, QPX_CONFIG_MAX_IN_FLIGHT_SLOTS, 32)); /* optional settings */
//!
//! qpx_replica *r;
//! check(qpx_replica_new(cfg, records, n_records, now_ns(), &r)); /* durable records, in order */
//! qpx_config_free(cfg);                        /* the replica keeps its own copy */
//!
//! for (;;) {                                   /* after every call: drain */
//!   qpx_action a;
//!   int32_t rc = qpx_poll(r, &a);
//!   if (rc == QPX_EMPTY) break;
//!   switch (a.kind) {
//!   case QPX_ACTION_PERSIST:   /* qpx_action_record(r, k, ...) for k < a.count: append + fsync,  */
//!                              /* then send qpx_action_then(r, k, ...) for k < a.then_count,     */
//!                              /* then, after draining, qpx_persisted(r, now, a.id)              */
//!   case QPX_ACTION_SEND:      /* send a.bytes to a.peer                                         */
//!   case QPX_ACTION_COMMIT:    /* apply qpx_action_entry(r, k, ...) for k < a.count, slot a.slot */
//!   case QPX_ACTION_COMMITTED: /* answer the client of proposal a.id                             */
//!   default: break;            /* new kinds may appear in minor versions                         */
//!   }
//! }
//! uint64_t deadline;
//! if (qpx_next_deadline(r, &deadline) == QPX_OK) { /* arm a timer; then qpx_handle_timeout */ }
//! ```
//!
//! `examples/smoke.c` in the crate is a complete three-replica program; CI runs it on Linux,
//! macOS, Windows, an Android emulator and an iOS simulator.
//!
//! # Contract
//!
//! (Also stated in `include/quepaxa.h`.)
//!
//! - Every function returns a `QPX_*` status (`0` = ok, positive = informational,
//!   negative = error) unless stated otherwise. [`qpx_status_str`] names it and
//!   [`qpx_last_error`] describes the most recent failing call on the calling thread.
//! - **Draining:** after any mutating call, call [`qpx_poll`] until it returns
//!   `QPX_EMPTY` before the next mutating call (`QPX_ERR_NOT_DRAINED` otherwise).
//!   `qpx_persisted` is itself a mutating call: collect persist ids while draining and
//!   acknowledge the highest one afterwards (it covers every earlier persist).
//! - **Persist before send:** never send a persist's `then` messages before its records
//!   are durable.
//! - **Borrowed memory:** `qpx_bytes` returned by [`qpx_poll`] and the `qpx_action_*`
//!   accessors borrow from the handle and stay valid until the next call on that handle;
//!   copy what you keep. Inputs are copied by the library; you keep ownership.
//! - **Threads:** a handle may move between threads, but calls on one handle must not
//!   overlap. Different handles are independent.
//! - **Panics** never cross the boundary: a panic inside the library returns
//!   `QPX_ERR_PANIC` and poisons the handle; every later call on it returns
//!   `QPX_ERR_POISONED`. Free it with [`qpx_replica_free`].
//!
//! # Versioning
//!
//! [`qpx_abi_version`] returns `(major << 16) | minor`; compare it with
//! `QPX_ABI_VERSION_MAJOR`/`MINOR` from the header you compiled against. Settings and
//! metrics are not structs: the configuration is an opaque object set option by option
//! ([`qpx_config_set`]) and metrics are read one by one ([`qpx_metric`]), so a new one is a
//! new constant, and an option or metric the library does not know is an explicit
//! `QPX_ERR_INVALID_ARGUMENT`. The only structs are outputs with a fixed layout (`qpx_bytes`,
//! `qpx_action`, `qpx_entry`). Before 1.0 a minor ABI bump may be incompatible; the
//! changelog says when.
#![expect(non_camel_case_types, reason = "C naming for exported types")]
// Panics across the C ABI are caught, but production code should not rely on that.
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

use std::cell::RefCell;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::{ptr, slice};

use bytes::Bytes;
use quepaxa::{Action, Error, Replica, Timestamp};

mod actions;
mod config;
mod ops;

pub use actions::*;
pub use config::*;
pub use ops::*;

/// ABI major version: incompatible changes bump it. While it is 0 the ABI is unstable and
/// every minor bump may be incompatible.
pub const QPX_ABI_VERSION_MAJOR: u32 = 0;
/// ABI minor version: additive changes bump it (any change while the major is 0).
/// 0.2: `qpx_install_snapshot` may return `QPX_IGNORED`.
/// 0.3: size-aware `qpx_config_init`, `qpx_get_metrics`, `qpx_last_error`, strict draining.
/// 0.4: `qpx_config.leader_order` (appended; older layouts keep the default order).
/// 0.5: membership changes: `qpx_propose_reconfiguration`, `QPX_ACTION_RECONFIGURED`,
/// `qpx_action_member`, `QPX_ERR_RECONFIGURATION_PENDING`.
/// 0.6: `QPX_ACTION_RETIRED`.
/// 0.7: opaque `qpx_config` (`qpx_config_new`, `qpx_config_set`, `qpx_config_set_leader_order`,
/// `qpx_config_free`) and `qpx_metric` replace the `qpx_config` and `qpx_metrics` structs,
/// `qpx_config_init` and `qpx_get_metrics` (incompatible).
/// 0.8: `QPX_ERR_REQUEST_ID_EXHAUSTED`; read ids use a separate range;
/// `QPX_METRIC_STEPPED_ASIDE`.
/// 0.9: `QPX_DROP_SUPERSEDED`, `QPX_DROP_UNRESOLVED`.
/// 0.10: leader placement: `QPX_CONFIG_PLACEMENT*`, `QPX_METRIC_SUSPICIONS`,
/// `QPX_METRIC_PLACEMENT_MOVES`, `QPX_METRIC_EPOCH`, `QPX_METRIC_LEADER_POSITION`.
/// 0.11: batch references: `QPX_CONFIG_INLINE_BATCH_BYTES`, `QPX_METRIC_DATA_SENT`,
/// `QPX_METRIC_FETCHES`, `QPX_METRIC_FETCH_RETRIES`, `QPX_METRIC_FETCHES_SERVED`,
/// `QPX_METRIC_PARKED_REQUESTS`.
/// 0.12: online pipeline tuner: `QPX_CONFIG_TUNE_IN_FLIGHT_SLOTS`,
/// `QPX_METRIC_IN_FLIGHT_SLOTS`, `QPX_METRIC_PIPELINE_ADJUSTMENTS`.
/// 0.13: `QPX_CONFIG_CONTENT_CACHE_BYTES`, `QPX_OUTBOUND_*`, `qpx_action_then_class`,
/// `qpx_set_in_flight_slots`, `QPX_METRIC_HEDGES_AT_BOUND`, `QPX_METRIC_FORWARD_RESENDS`,
/// `QPX_METRIC_FORWARD_RESENT_BYTES`.
pub const QPX_ABI_VERSION_MINOR: u32 = 13;

/// Success.
pub const QPX_OK: i32 = 0;
/// No action, deadline or value to report.
pub const QPX_EMPTY: i32 = 1;
/// The output buffer is too small; the required length was written.
pub const QPX_BUFFER_TOO_SMALL: i32 = 2;
/// The call had no effect: the snapshot is older than what the replica already emitted.
pub const QPX_IGNORED: i32 = 3;
/// A null pointer, unknown option or metric, out-of-range value or index.
pub const QPX_ERR_INVALID_ARGUMENT: i32 = -1;
/// The configuration is invalid.
pub const QPX_ERR_INVALID_CONFIG: i32 = -2;
/// A durable record passed to `qpx_replica_new` is corrupt.
pub const QPX_ERR_CORRUPT_RECORD: i32 = -3;
/// Too many outstanding proposals.
pub const QPX_ERR_BUSY: i32 = -4;
/// The payload does not fit in one batch.
pub const QPX_ERR_PAYLOAD_TOO_LARGE: i32 = -5;
/// The replica fenced itself after a storage failure.
pub const QPX_ERR_FENCED: i32 = -6;
/// Actions from the previous call were not drained.
pub const QPX_ERR_NOT_DRAINED: i32 = -7;
/// Unknown or repeated persist id.
pub const QPX_ERR_UNKNOWN_PERSIST_ID: i32 = -8;
/// Malformed core state for `qpx_compact` / `qpx_install_snapshot`.
pub const QPX_ERR_INVALID_CORE_STATE: i32 = -9;
/// A membership change has not taken effect yet (ABI 0.5).
pub const QPX_ERR_RECONFIGURATION_PENDING: i32 = -10;
/// Request ids exhausted in this incarnation; restart from durable records (ABI 0.8).
pub const QPX_ERR_REQUEST_ID_EXHAUSTED: i32 = -11;
/// The library panicked; the handle is now poisoned.
pub const QPX_ERR_PANIC: i32 = -100;
/// The handle panicked earlier and is unusable.
pub const QPX_ERR_POISONED: i32 = -101;

/// Append `records` durably after earlier persists, then send each `then` message, then
/// call `qpx_persisted(id)`. If `QPX_PERSIST_REPLACE` is set in `flags`, atomically
/// replace all earlier records instead of appending.
pub const QPX_ACTION_PERSIST: u32 = 1;
/// Send `bytes` to `peer` (`flags` = `QPX_OUTBOUND_*`).
pub const QPX_ACTION_SEND: u32 = 2;
/// Apply the `count` entries of `slot` (read them with `qpx_action_entry`).
pub const QPX_ACTION_COMMIT: u32 = 3;
/// Local proposal `id` committed at or before `slot`.
pub const QPX_ACTION_COMMITTED: u32 = 4;
/// Read barrier `id` is ready once commits up to `slot` are applied.
pub const QPX_ACTION_READ_READY: u32 = 5;
/// Fetch `peer`'s application snapshot covering `slot` and call `qpx_install_snapshot`.
pub const QPX_ACTION_SNAPSHOT_NEEDED: u32 = 6;
/// Local proposal `id` will not be reported again (`flags` = `QPX_DROP_*`). With
/// `QPX_DROP_FENCED` the outcome is unknown: it may still commit, as after a crash.
pub const QPX_ACTION_DROPPED: u32 = 7;
/// A membership change was applied: from slot `slot`, the `count` members (read them with
/// `qpx_action_member`, preferred leaders first) form epoch `id` (ABI 0.5).
pub const QPX_ACTION_RECONFIGURED: u32 = 8;
/// This replica is not a member of epoch `id`, and a majority of that epoch's members
/// durably know every slot before it: it may shut down, unless a later change added it
/// back (ABI 0.6).
pub const QPX_ACTION_RETIRED: u32 = 9;

/// `flags` bit of `QPX_ACTION_PERSIST`: replace all earlier records.
pub const QPX_PERSIST_REPLACE: u32 = 1;
/// `flags` of `QPX_ACTION_DROPPED`: the replica is fenced (outcome unknown).
pub const QPX_DROP_FENCED: u32 = 1;
/// `flags` of `QPX_ACTION_DROPPED`: a membership change was decided but ignored, because
/// another change or a rotation came first. Nothing changed (ABI 0.9).
pub const QPX_DROP_SUPERSEDED: u32 = 2;
/// `flags` of `QPX_ACTION_DROPPED`: a membership change was decided, but an installed
/// snapshot hid whether it was applied; check the members in force (ABI 0.9).
pub const QPX_DROP_UNRESOLVED: u32 = 3;

/// `flags` of `QPX_ACTION_SEND` (and `qpx_action_then_class`): latency-sensitive consensus
/// control message (ABI 0.13).
pub const QPX_OUTBOUND_CONTROL: u32 = 1;
/// `flags` of `QPX_ACTION_SEND` (and `qpx_action_then_class`): ordinary consensus payload
/// message (ABI 0.13).
pub const QPX_OUTBOUND_CONSENSUS: u32 = 2;
/// `flags` of `QPX_ACTION_SEND` (and `qpx_action_then_class`): large bulk data/catch-up
/// message (ABI 0.13).
pub const QPX_OUTBOUND_BULK: u32 = 3;

/// A borrowed byte range. `ptr` may be null when `len` is 0.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct qpx_bytes {
    /// First byte.
    pub ptr: *const u8,
    /// Length in bytes.
    pub len: usize,
}

impl qpx_bytes {
    const EMPTY: Self = Self { ptr: ptr::null(), len: 0 };

    fn of(b: &[u8]) -> Self {
        if b.is_empty() { Self::EMPTY } else { Self { ptr: b.as_ptr(), len: b.len() } }
    }
}

/// An opaque replica handle.
#[derive(Debug)]
pub struct qpx_replica {
    replica: Replica,
    queue: VecDeque<Action>,
    current: Option<Action>,
    /// `qpx_poll` returned `QPX_EMPTY` since the last mutating call.
    drained: bool,
    poisoned: bool,
}

thread_local! {
    static LAST_ERROR: RefCell<String> = const { RefCell::new(String::new()) };
}

/// Whether `ptr` is non-null and properly aligned for `T`.
pub(crate) fn valid_mut<T>(ptr: *mut T) -> bool {
    !ptr.is_null() && ptr.is_aligned()
}

/// Whether `ptr` is non-null and properly aligned for `T`.
pub(crate) fn valid_const<T>(ptr: *const T) -> bool {
    !ptr.is_null() && ptr.is_aligned()
}

/// Maximum slice length for `T` accepted by `slice::from_raw_parts`.
pub(crate) fn max_slice_len<T>() -> usize {
    (isize::MAX as usize).checked_div(std::mem::size_of::<T>()).unwrap_or(isize::MAX as usize)
}

/// An argument check failed before the call reached the replica.
pub(crate) fn invalid() -> i32 {
    set_last_error("invalid argument: null/misaligned pointer or out-of-range value");
    QPX_ERR_INVALID_ARGUMENT
}

/// Runs `f` across the FFI boundary without unwinding, reporting panics as `QPX_ERR_PANIC`.
pub(crate) fn ffi_guard(f: impl FnOnce() -> i32) -> i32 {
    set_last_error("");
    let rc = catch_unwind(AssertUnwindSafe(f)).unwrap_or(QPX_ERR_PANIC);
    note(rc)
}

pub(crate) fn set_last_error(msg: &str) {
    // `try_with`: a call from a TLS destructor after ours ran loses the message, not the
    // process (a panic here would unwind across the C boundary). Strip interior NULs so the
    // C string length always matches `out_len - 1`.
    let _ = LAST_ERROR.try_with(|e| {
        let mut slot = e.borrow_mut();
        slot.clear();
        for part in msg.split('\0') {
            slot.push_str(part);
        }
    });
}

/// Records a failing status's description unless a more specific one was set.
fn note(rc: i32) -> i32 {
    if rc < 0 {
        let _ = LAST_ERROR.try_with(|e| {
            if e.borrow().is_empty() {
                // SAFETY: `qpx_status_str` returns a static NUL-terminated string.
                let s = unsafe { std::ffi::CStr::from_ptr(qpx_status_str(rc)) };
                *e.borrow_mut() = s.to_string_lossy().into_owned();
            }
        });
    }
    rc
}

impl qpx_replica {
    fn pull(&mut self) {
        let mut out = Vec::new();
        self.replica.poll_actions(&mut out);
        self.queue.extend(out);
    }
}

pub(crate) fn code(e: Error) -> i32 {
    set_last_error(&e.to_string());
    match e {
        Error::InvalidConfig(_) => QPX_ERR_INVALID_CONFIG,
        Error::CorruptRecord { .. } => QPX_ERR_CORRUPT_RECORD,
        Error::Busy => QPX_ERR_BUSY,
        Error::PayloadTooLarge => QPX_ERR_PAYLOAD_TOO_LARGE,
        Error::Fenced => QPX_ERR_FENCED,
        Error::NotDrained => QPX_ERR_NOT_DRAINED,
        Error::UnknownPersistId => QPX_ERR_UNKNOWN_PERSIST_ID,
        Error::InvalidCoreState => QPX_ERR_INVALID_CORE_STATE,
        Error::ReconfigurationPending => QPX_ERR_RECONFIGURATION_PENDING,
        Error::RequestIdExhausted => QPX_ERR_REQUEST_ID_EXHAUSTED,
        _ => QPX_ERR_INVALID_ARGUMENT,
    }
}

/// Runs `f` on a live handle, converting panics and poisoning.
pub(crate) fn with(h: *mut qpx_replica, f: impl FnOnce(&mut qpx_replica) -> i32) -> i32 {
    set_last_error("");
    note(with_inner(h, f))
}

fn with_inner(h: *mut qpx_replica, f: impl FnOnce(&mut qpx_replica) -> i32) -> i32 {
    if !valid_mut(h) {
        return invalid();
    }
    // SAFETY: checked non-null and aligned; the caller passes a handle from `qpx_replica_new`
    // that is not used concurrently.
    let Some(h) = (unsafe { h.as_mut() }) else { return invalid() };
    if h.poisoned {
        return QPX_ERR_POISONED;
    }
    match catch_unwind(AssertUnwindSafe(|| f(h))) {
        Ok(rc) => rc,
        Err(_) => {
            h.poisoned = true;
            QPX_ERR_PANIC
        }
    }
}

/// A mutating call: refuses while actions are undrained, then queues new actions.
pub(crate) fn mutate(h: *mut qpx_replica, f: impl FnOnce(&mut Replica) -> Result<(), Error>) -> i32 {
    mutate_with(h, || Some(()), |r, ()| f(r))
}

/// Like [`mutate`], but parses caller-supplied slices inside [`with`] so `LAST_ERROR` is
/// cleared first, invalid/poisoned/undrained handles reject before copying, and a panic during
/// parsing poisons `h` consistently with `QPX_ERR_PANIC`.
pub(crate) fn mutate_with<T>(
    h: *mut qpx_replica,
    parse: impl FnOnce() -> Option<T>,
    f: impl FnOnce(&mut Replica, T) -> Result<(), Error>,
) -> i32 {
    with(h, |h| {
        if !h.drained {
            return QPX_ERR_NOT_DRAINED;
        }
        let Some(input) = parse() else {
            return invalid();
        };
        h.current = None;
        let rc = match f(&mut h.replica, input) {
            Ok(()) => QPX_OK,
            Err(e) => code(e),
        };
        h.pull();
        // Nothing new to take means nothing to drain.
        h.drained = h.queue.is_empty();
        rc
    })
}

/// # Safety
/// `ptr` must point to `len` readable bytes (or `len` must be 0).
pub(crate) unsafe fn bytes_from(ptr: *const u8, len: usize) -> Option<Bytes> {
    if len == 0 {
        return Some(Bytes::new());
    }
    if ptr.is_null() || len > max_slice_len::<u8>() {
        return None;
    }
    // SAFETY: `ptr` is non-null (and `u8` has alignment 1), `len <= isize::MAX`, and the
    // caller guarantees `len` readable bytes.
    Some(Bytes::copy_from_slice(unsafe { slice::from_raw_parts(ptr, len) }))
}

/// `(major << 16) | minor`.
#[unsafe(no_mangle)]
pub extern "C" fn qpx_abi_version() -> u32 {
    (QPX_ABI_VERSION_MAJOR << 16) | QPX_ABI_VERSION_MINOR
}

/// Static, NUL-terminated description of a status code.
#[unsafe(no_mangle)]
pub extern "C" fn qpx_status_str(status: i32) -> *const std::ffi::c_char {
    let s: &'static [u8] = match status {
        QPX_OK => b"ok\0",
        QPX_EMPTY => b"empty\0",
        QPX_BUFFER_TOO_SMALL => b"buffer too small\0",
        QPX_IGNORED => b"ignored: snapshot older than the emitted prefix\0",
        QPX_ERR_INVALID_ARGUMENT => b"invalid argument\0",
        QPX_ERR_INVALID_CONFIG => b"invalid config\0",
        QPX_ERR_CORRUPT_RECORD => b"corrupt durable record\0",
        QPX_ERR_BUSY => b"too many outstanding proposals\0",
        QPX_ERR_PAYLOAD_TOO_LARGE => b"payload too large\0",
        QPX_ERR_FENCED => b"replica fenced after a storage failure\0",
        QPX_ERR_NOT_DRAINED => b"actions not drained\0",
        QPX_ERR_UNKNOWN_PERSIST_ID => b"unknown persist id\0",
        QPX_ERR_INVALID_CORE_STATE => b"invalid core state\0",
        QPX_ERR_RECONFIGURATION_PENDING => b"a membership change has not taken effect yet\0",
        QPX_ERR_REQUEST_ID_EXHAUSTED => b"request id space exhausted; restart from durable records\0",
        QPX_ERR_PANIC => b"internal panic; handle poisoned\0",
        QPX_ERR_POISONED => b"handle poisoned by an earlier panic\0",
        _ => b"unknown status\0",
    };
    s.as_ptr().cast()
}

/// Creates a replica with configuration `cfg` (copied; free it whenever) from
/// `n_records` durable records (in persisted order).
///
/// # Safety
/// `cfg` must come from `qpx_config_new`; `records` must point to `n_records` valid
/// `qpx_bytes`; `out` must be writable. On success `*out` owns a handle to release with `qpx_replica_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_replica_new(
    cfg: *const qpx_config,
    records: *const qpx_bytes,
    n_records: usize,
    now_ns: u64,
    out: *mut *mut qpx_replica,
) -> i32 {
    ffi_guard(|| {
        if !valid_mut(out) || !valid_const(cfg) {
            return invalid();
        }
        // SAFETY: checked non-null and aligned; guaranteed live by the caller.
        let Some(cfg) = (unsafe { cfg.as_ref() }) else { return invalid() };
        let config = cfg.config.clone();
        let raw: &[qpx_bytes] = if n_records == 0 {
            &[]
        } else if !valid_const(records) || n_records > max_slice_len::<qpx_bytes>() {
            return invalid();
        } else {
            // SAFETY: checked non-null, aligned, and within `isize::MAX` bytes; caller
            // guarantees `n_records` valid `qpx_bytes` elements.
            unsafe { slice::from_raw_parts(records, n_records) }
        };
        let mut durable = Vec::with_capacity(raw.len());
        for r in raw {
            // SAFETY: guaranteed by the caller.
            let Some(b) = (unsafe { bytes_from(r.ptr, r.len) }) else { return invalid() };
            durable.push(b);
        }
        match Replica::new(config, durable, Timestamp(now_ns)) {
            Ok(replica) => {
                let mut h = Box::new(qpx_replica {
                    replica,
                    queue: VecDeque::new(),
                    current: None,
                    drained: false,
                    poisoned: false,
                });
                h.pull();
                h.drained = h.queue.is_empty();
                // SAFETY: checked non-null and aligned above; caller guarantees it is writable.
                unsafe { out.write(Box::into_raw(h)) };
                QPX_OK
            }
            Err(e) => code(e),
        }
    })
}

/// Releases a handle (null is ignored).
///
/// # Safety
/// `h` must come from `qpx_replica_new` and not be used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_replica_free(h: *mut qpx_replica) {
    if valid_mut(h) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: the caller hands back ownership of a handle from `qpx_replica_new`.
            drop(unsafe { Box::from_raw(h) });
        }));
    }
}

/// Copies the description of the calling thread's most recent failing call (empty if the
/// last call succeeded) as a NUL-terminated string. Two-call pattern: with too small a
/// `cap` it returns `QPX_BUFFER_TOO_SMALL` after writing the needed size (including the
/// NUL) to `out_len`.
///
/// # Safety
/// `buf` must be writable for `cap` bytes (or null with `cap` 0); `out_len` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_last_error(buf: *mut std::ffi::c_char, cap: usize, out_len: *mut usize) -> i32 {
    catch_unwind(AssertUnwindSafe(|| {
        if !valid_mut(out_len) || (buf.is_null() && cap > 0) {
            return QPX_ERR_INVALID_ARGUMENT;
        }
        // SAFETY: validated `out_len` and `buf`/`cap` above.
        let copy =
            |msg: &str| unsafe { copy_out_bytes(msg.as_bytes(), buf.cast::<u8>(), cap, out_len, true) };
        LAST_ERROR.try_with(|e| copy(&e.borrow())).unwrap_or_else(|_| copy(""))
    }))
    .unwrap_or(QPX_ERR_PANIC)
}

const _: () = {
    const fn assert_send<T: Send>() {}
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send::<qpx_replica>();
    assert_send_sync::<qpx_config>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use quepaxa::{Config, NodeId};

    #[test]
    fn request_id_exhaustion_has_an_explicit_status() {
        assert_eq!(code(Error::RequestIdExhausted), QPX_ERR_REQUEST_ID_EXHAUSTED);
        // SAFETY: the returned status description is static and NUL-terminated.
        let message = unsafe { std::ffi::CStr::from_ptr(qpx_status_str(QPX_ERR_REQUEST_ID_EXHAUSTED)) };
        assert_eq!(message.to_str().unwrap(), Error::RequestIdExhausted.to_string());
    }

    #[test]
    fn a_panic_poisons_the_handle() {
        let cfg = Config::new([1; 16], NodeId(0), vec![NodeId(0)], [1; 32]);
        let replica = Replica::new(cfg, [], Timestamp(0)).unwrap();
        let h = Box::into_raw(Box::new(qpx_replica {
            replica,
            queue: VecDeque::new(),
            current: None,
            drained: false,
            poisoned: false,
        }));
        assert_eq!(with(h, |_| panic!("boom")), QPX_ERR_PANIC);
        assert_eq!(with(h, |_| QPX_OK), QPX_ERR_POISONED);
        // SAFETY: `h` came from `Box::into_raw` above.
        unsafe { qpx_replica_free(h) };
    }

    #[test]
    fn parse_panic_in_mutate_with_clears_stale_error_and_poisons_handle() {
        let cfg = Config::new([1; 16], NodeId(0), vec![NodeId(0)], [1; 32]);
        let mut replica = Replica::new(cfg, [], Timestamp(0)).unwrap();
        replica.poll_actions(&mut Vec::new());
        let h = Box::into_raw(Box::new(qpx_replica {
            replica,
            queue: VecDeque::new(),
            current: None,
            drained: true,
            poisoned: false,
        }));
        // Seed a stale error from an earlier call on this thread.
        set_last_error("stale error from earlier call");
        // Invalid input returns invalid argument without poisoning or clearing `drained`.
        assert_eq!(mutate_with::<()>(h, || None, |_, _| Ok(())), QPX_ERR_INVALID_ARGUMENT);
        assert_eq!(mutate_with(h, || Some(()), |_, _| Ok(())), QPX_OK);

        // A panic during input parsing must replace stale LAST_ERROR and poison the handle.
        set_last_error("stale error from earlier call");
        assert_eq!(mutate_with::<()>(h, || panic!("parse boom"), |_, _| Ok(())), QPX_ERR_PANIC);
        let msg = LAST_ERROR.with(|e| e.borrow().clone());
        assert_eq!(msg, "internal panic; handle poisoned");
        assert_eq!(mutate_with(h, || Some(()), |_, _| Ok(())), QPX_ERR_POISONED);
        // SAFETY: `h` came from `Box::into_raw` above.
        unsafe { qpx_replica_free(h) };
    }
}
