//! Stable C ABI over the fast, low-latency [`quepaxa`] consensus core for C, C++, Go, Swift,
//! Kotlin/JNI, Python (ctypes/cffi), or any language that can call C.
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
//! check(qpx_replica_bootstrap(cfg, now_ns(), &r)); /* genesis; or qpx_replica_new to recover */
//! qpx_config_free(cfg);                        /* the replica keeps its own copy */
//!
//! for (;;) {                                   /* after every call: drain */
//!   qpx_action a;
//!   int32_t rc = qpx_poll(r, &a);
//!   if (rc == QPX_EMPTY) break;
//!   switch (a.kind) {
//!   case QPX_ACTION_PERSIST:   /* qpx_action_record(r, k, &head, &tail) for k < a.count, */
//!                              /* then send qpx_action_then(r, k, &to, &head, &tail),      */
//!                              /* then, after draining, qpx_persisted(r, now, a.id)        */
//!   case QPX_ACTION_SEND:      /* send a.head + a.tail to a.peer                           */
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
//!   accessors borrow from the current action inside the handle and stay valid until the
//!   next [`qpx_poll`], any mutating call, or [`qpx_replica_free`] (pure queries and
//!   repeated `qpx_action_*` calls, such as `qpx_action_record(k)` across multiple
//!   indices, do not invalidate prior borrowed pointers); copy what you keep beyond that.
//!   Inputs are copied by the library; you keep ownership.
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
//! `qpx_action`, `qpx_entry`, `qpx_packet_header`, `qpx_member_view`). Starting at 1.0,
//! minor ABI bumps are strictly additive and backwards-compatible; only incompatible changes
//! bump the major version.
#![expect(non_camel_case_types, reason = "C naming for exported types")]
// Panics across the C ABI are caught, but production code should not rely on that.
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

use std::cell::{RefCell, UnsafeCell};
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::atomic::AtomicBool;

use quepaxa::{Action, Replica};

// Declare `handle` first so `cbindgen` keeps `qpx_replica_new`/`free`/`last_error` in place.
mod handle;

mod actions;
mod config;
mod metrics;
mod ops;
mod query;
mod status;

pub use actions::*;
pub use config::*;
pub(crate) use handle::{byte_slice, bytes_from, init_replica, mutate, mutate_with, with};
pub use handle::{qpx_last_error, qpx_replica_bootstrap, qpx_replica_free, qpx_replica_new};
pub use metrics::*;
pub use ops::*;
pub use query::*;
pub(crate) use status::code;

/// ABI major version: incompatible changes bump it. Starting at 1, minor bumps are
/// strictly additive and backwards-compatible.
pub const QPX_ABI_VERSION_MAJOR: u32 = 2;
/// ABI minor version: additive, backwards-compatible changes bump it.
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
/// 0.14: 2-segment borrowed frames (`qpx_action.{head,tail}`, `qpx_action_record`,
/// `qpx_action_then`), `qpx_incarnation`, `qpx_emitted_index`, `qpx_wire_cluster_id`,
/// `qpx_peek_header`, `qpx_members_count`, `qpx_member`, `qpx_propose_leader_order`,
/// `qpx_recover_new_cluster`.
/// 1.0: C ABI 1.0 freeze (freezes the 0.14 layout, constants, and exported symbols).
/// 1.1: `qpx_is_idle`, `qpx_note_peer_rtt`.
/// 1.2: `qpx_replica_bootstrap`, `qpx_fence`, `qpx_can_install_snapshot`, `qpx_is_member`,
/// `QPX_CONFIG_FOLLOW_INTERVAL_NS`, `QPX_CONFIG_PROBE_PEER_RTT`, `QPX_CONFIG_MAX_OUTSTANDING_BYTES`,
/// `qpx_packet_header.from_incarnation`, `QPX_ACTION_UNKNOWN`, `QPX_ERR_CONCURRENT_CALL`;
/// `qpx_storage_failed` drops dead `id` parameter.
/// 2.0: C ABI 2.0 freeze — breaks 1.x binary layout (`qpx_packet_header` expanded to 48 bytes
/// with `from_incarnation`; `qpx_storage_failed` drops `id`; `qpx_emitted_index` and
/// `qpx_core_state` require `qpx_poll` to be drained to `QPX_EMPTY` or return
/// `QPX_ERR_NOT_DRAINED`; `Error::OutOfRange` maps to `QPX_ERR_INVALID_ARGUMENT`).
pub const QPX_ABI_VERSION_MINOR: u32 = 0;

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
/// Handle is already in use by a concurrent call (ABI 1.2).
pub const QPX_ERR_CONCURRENT_CALL: i32 = -12;
/// The library panicked; the handle is now poisoned.
pub const QPX_ERR_PANIC: i32 = -100;
/// The handle panicked earlier and is unusable.
pub const QPX_ERR_POISONED: i32 = -101;

/// Append `records` durably after earlier persists, then send each `then` message, then
/// call `qpx_persisted(id)`. If `QPX_PERSIST_REPLACE` is set in `flags`, atomically
/// replace all earlier records instead of appending.
pub const QPX_ACTION_PERSIST: u32 = 1;
/// Send `head` followed by `tail` to `peer` (`flags` = `QPX_OUTBOUND_*`).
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
/// An unknown [`quepaxa::Action`] variant from a newer core release (ABI 1.2).
pub const QPX_ACTION_UNKNOWN: u32 = 10;

/// `flags` bit of `QPX_ACTION_PERSIST`: atomically replace all earlier durable records.
///
/// Ordering contract: the host MUST durably persist its own application snapshot (covering
/// `through`) BEFORE executing a `QPX_PERSIST_REPLACE` record replacement. Replacing durable
/// log records first and crashing before the application snapshot is durable loses the prefix
/// `0..=through`. If replacing records fails, call `qpx_storage_failed` (fencing the replica)
/// and recover from durable storage without emitting `then` sends.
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

#[derive(Debug)]
pub(crate) struct ReplicaInner {
    replica: Replica,
    queue: VecDeque<Action>,
    current: Option<Action>,
    /// `qpx_poll` returned `QPX_EMPTY` since the last mutating call.
    drained: bool,
    poisoned: bool,
}

/// An opaque replica handle.
#[derive(Debug)]
pub struct qpx_replica {
    busy: AtomicBool,
    inner: UnsafeCell<ReplicaInner>,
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
pub(crate) fn note(rc: i32) -> i32 {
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

pub(crate) fn with_last_error<R>(mut f: impl FnMut(&str) -> R) -> R {
    LAST_ERROR.try_with(|e| f(&e.borrow())).unwrap_or_else(|_| f(""))
}

/// `(major << 16) | minor`.
#[unsafe(no_mangle)]
pub extern "C" fn qpx_abi_version() -> u32 {
    (QPX_ABI_VERSION_MAJOR << 16) | QPX_ABI_VERSION_MINOR
}

/// Static, NUL-terminated description of a status code.
#[unsafe(no_mangle)]
pub extern "C" fn qpx_status_str(status: i32) -> *const std::ffi::c_char {
    status::status_str(status)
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
    use quepaxa::Error;

    #[test]
    fn request_id_exhaustion_has_an_explicit_status() {
        assert_eq!(code(Error::RequestIdExhausted), QPX_ERR_REQUEST_ID_EXHAUSTED);
        // SAFETY: the returned status description is static and NUL-terminated.
        let message = unsafe { std::ffi::CStr::from_ptr(qpx_status_str(QPX_ERR_REQUEST_ID_EXHAUSTED)) };
        assert_eq!(message.to_str().unwrap(), Error::RequestIdExhausted.to_string());
    }
}
