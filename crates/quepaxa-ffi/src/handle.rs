//! Handle lifecycle, panic-guard dispatch, and thread-local last error accessors.

use std::cell::UnsafeCell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use quepaxa::{Action, Error, Replica, Timestamp};

use crate::{
    QPX_ERR_CONCURRENT_CALL, QPX_ERR_INVALID_ARGUMENT, QPX_ERR_NOT_DRAINED, QPX_ERR_PANIC, QPX_ERR_POISONED,
    QPX_OK, ReplicaInner, code, copy_out_bytes, ffi_guard, invalid, max_slice_len, note, qpx_bytes,
    qpx_config, qpx_replica, set_last_error, valid_const, valid_mut, with_last_error,
};

impl ReplicaInner {
    fn pull(&mut self) {
        let mut out = Vec::new();
        self.replica.poll_actions(&mut out);
        self.queue.extend(out);
    }
}

impl qpx_replica {
    pub(crate) fn from_replica(replica: Replica) -> *mut Self {
        let mut inner = ReplicaInner {
            replica,
            queue: std::collections::VecDeque::new(),
            current: None,
            drained: false,
            poisoned: false,
        };
        inner.pull();
        inner.drained = inner.queue.is_empty();
        Box::into_raw(Box::new(Self { busy: AtomicBool::new(false), inner: UnsafeCell::new(inner) }))
    }
}

struct BusyGuard<'a>(&'a AtomicBool);

impl Drop for BusyGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Runs `f` on a live handle, rejecting concurrent calls (`QPX_ERR_CONCURRENT_CALL`) and
/// converting panics and poisoning.
pub(crate) fn with(h: *mut qpx_replica, f: impl FnOnce(&mut ReplicaInner) -> i32) -> i32 {
    set_last_error("");
    note(with_inner(h, f))
}

fn with_inner(h: *mut qpx_replica, f: impl FnOnce(&mut ReplicaInner) -> i32) -> i32 {
    if !valid_mut(h) {
        return invalid();
    }
    // SAFETY: `h` is non-null, aligned, and points to a live `qpx_replica` from `qpx_replica_new`
    // (caller contract: not concurrently freed). Only a shared `&qpx_replica` is formed before
    // `busy` is acquired, avoiding any `&mut` alias under Stacked Borrows.
    let handle = unsafe { &*h };
    if handle.busy.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed).is_err() {
        set_last_error("concurrent call on the same qpx_replica handle");
        return QPX_ERR_CONCURRENT_CALL;
    }
    let _guard = BusyGuard(&handle.busy);

    // SAFETY: `busy` transitioned `false -> true` with `Acquire`, granting exclusive access to
    // `inner` until `_guard` drops.
    let inner = unsafe { &mut *handle.inner.get() };
    if inner.poisoned {
        return QPX_ERR_POISONED;
    }
    match catch_unwind(AssertUnwindSafe(|| f(inner))) {
        Ok(rc) => rc,
        Err(_) => {
            inner.poisoned = true;
            QPX_ERR_PANIC
        }
    }
}

/// Checks `out`, runs `f` under [`with`], and writes the returned value to `*out`.
///
/// # Safety
/// `out` must be writable when non-null and aligned.
pub(crate) unsafe fn write_out<T>(
    h: *mut qpx_replica,
    out: *mut T,
    f: impl FnOnce(&mut ReplicaInner) -> Result<T, i32>,
) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |inner| match f(inner) {
        Ok(v) => {
            // SAFETY: checked non-null and aligned; caller guarantees `out` is writable.
            unsafe { out.write(v) };
            QPX_OK
        }
        Err(rc) => rc,
    })
}

/// Checks `out`, runs [`mutate_with`], and writes the returned value to `*out` on success.
///
/// # Safety
/// `out` must be writable when non-null and aligned.
pub(crate) unsafe fn mutate_out<T, U>(
    h: *mut qpx_replica,
    out: *mut U,
    parse: impl FnOnce() -> Option<T>,
    f: impl FnOnce(&mut Replica, T) -> Result<U, Error>,
) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    mutate_with(h, parse, |r, input| {
        let v = f(r, input)?;
        // SAFETY: checked non-null and aligned; caller guarantees `out` is writable.
        unsafe { out.write(v) };
        Ok(())
    })
}

/// A mutating call: refuses while actions are undrained, then queues new actions.
pub(crate) fn mutate(h: *mut qpx_replica, f: impl FnOnce(&mut Replica) -> Result<(), Error>) -> i32 {
    mutate_with(h, || Some(()), |r, ()| f(r))
}

/// Fencing / storage-failure call: succeeds even while actions are unpolled in `queue`,
/// clearing borrowed `current` and discarding unpolled `Send`/`Persist` actions while
/// preserving causal state-machine reports before invoking `f`.
pub(crate) fn fence_mutate(h: *mut qpx_replica, f: impl FnOnce(&mut Replica) -> Result<(), Error>) -> i32 {
    with(h, |h| {
        h.current = None;
        h.queue.retain(|a| !matches!(a, Action::Send(_) | Action::Persist { .. }));
        let rc = match f(&mut h.replica) {
            Ok(()) => QPX_OK,
            Err(e) => code(e),
        };
        h.pull();
        h.drained = h.queue.is_empty();
        rc
    })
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
pub(crate) unsafe fn byte_slice<'a>(ptr: *const u8, len: usize) -> Option<&'a [u8]> {
    if len == 0 {
        return Some(&[]);
    }
    if ptr.is_null() || len > max_slice_len::<u8>() {
        return None;
    }
    // SAFETY: `ptr` is non-null (and `u8` has alignment 1), `len <= isize::MAX`, and the
    // caller guarantees `len` readable bytes.
    Some(unsafe { slice::from_raw_parts(ptr, len) })
}

/// # Safety
/// `ptr` must point to `len` readable bytes (or `len` must be 0).
pub(crate) unsafe fn bytes_from(ptr: *const u8, len: usize) -> Option<Bytes> {
    // SAFETY: caller upholds `byte_slice` preconditions.
    unsafe { byte_slice(ptr, len) }.map(Bytes::copy_from_slice)
}

pub(crate) fn init_replica(
    cfg: *const qpx_config,
    out: *mut *mut qpx_replica,
    build: impl FnOnce(quepaxa::Config) -> Option<Result<Replica, Error>>,
) -> i32 {
    ffi_guard(|| {
        if !valid_mut(out) || !valid_const(cfg) {
            return invalid();
        }
        // SAFETY: checked non-null and aligned; guaranteed live by the caller.
        let Some(cfg) = (unsafe { cfg.as_ref() }) else { return invalid() };
        match build(cfg.config.clone()) {
            None => invalid(),
            Some(Ok(replica)) => {
                // SAFETY: checked non-null and aligned above; caller guarantees it is writable.
                unsafe { out.write(qpx_replica::from_replica(replica)) };
                QPX_OK
            }
            Some(Err(e)) => code(e),
        }
    })
}

/// Bootstraps a fresh replica from empty durable storage (cluster genesis) with
/// configuration `cfg` (copied; free it whenever) (ABI 1.2).
///
/// Use [`qpx_replica_new`] when recovering an existing replica from durable records.
///
/// # Safety
/// `cfg` must come from `qpx_config_new`; `out` must be writable. On success `*out` owns a
/// handle to release with `qpx_replica_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_replica_bootstrap(
    cfg: *const qpx_config,
    now_ns: u64,
    out: *mut *mut qpx_replica,
) -> i32 {
    init_replica(cfg, out, |config| Some(Replica::bootstrap(config, Timestamp(now_ns))))
}

/// Recovers a replica with configuration `cfg` (copied; free it whenever) from `n_records`
/// durable records (in persisted order). Rejects empty storage (`n_records == 0`) with
/// `QPX_ERR_INVALID_CONFIG`; use [`qpx_replica_bootstrap`] for fresh cluster genesis.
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
    init_replica(cfg, out, |config| {
        let raw: &[qpx_bytes] = if n_records == 0 {
            &[]
        } else if !valid_const(records) || n_records > max_slice_len::<Bytes>() {
            return None;
        } else {
            // SAFETY: checked non-null, aligned, and within `isize::MAX` bytes for both
            // `qpx_bytes` and `Vec<Bytes>` allocation; caller guarantees `n_records` valid
            // `qpx_bytes` elements.
            unsafe { slice::from_raw_parts(records, n_records) }
        };
        let mut durable = Vec::with_capacity(raw.len());
        for r in raw {
            // SAFETY: guaranteed by the caller.
            let b = unsafe { bytes_from(r.ptr, r.len) }?;
            durable.push(b);
        }
        Some(Replica::new(config, durable, Timestamp(now_ns)))
    })
}

/// Releases a handle (null is ignored).
///
/// # Safety
/// `h` must come from `qpx_replica_new` and not be used concurrently or afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_replica_free(h: *mut qpx_replica) {
    if valid_mut(h) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            #[cfg(debug_assertions)]
            {
                // SAFETY: caller guarantees `h` came from `qpx_replica_new` and is not used
                // concurrently; read `busy` via `&*h` before taking ownership with `Box::from_raw`.
                let busy = unsafe { &*h }.busy.load(Ordering::Acquire);
                debug_assert!(!busy, "qpx_replica_free called while another call is in flight");
            }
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
        with_last_error(|msg| unsafe { copy_out_bytes(msg.as_bytes(), buf.cast::<u8>(), cap, out_len, true) })
    }))
    .unwrap_or(QPX_ERR_PANIC)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    use quepaxa::{Config, NodeId};

    #[test]
    fn a_panic_poisons_the_handle() {
        let cfg = Config::new([1; 16], NodeId(0), vec![NodeId(0)], [1; 32]);
        let replica = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        let h = Box::into_raw(Box::new(qpx_replica {
            busy: AtomicBool::new(false),
            inner: UnsafeCell::new(ReplicaInner {
                replica,
                queue: VecDeque::new(),
                current: None,
                drained: false,
                poisoned: false,
            }),
        }));
        assert_eq!(with(h, |_| panic!("boom")), QPX_ERR_PANIC);
        assert_eq!(with(h, |_| QPX_OK), QPX_ERR_POISONED);
        // SAFETY: `h` came from `Box::into_raw` above.
        unsafe { qpx_replica_free(h) };
    }

    #[test]
    fn parse_panic_in_mutate_with_clears_stale_error_and_poisons_handle() {
        let cfg = Config::new([1; 16], NodeId(0), vec![NodeId(0)], [1; 32]);
        let mut replica = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        replica.poll_actions(&mut Vec::new());
        let h = Box::into_raw(Box::new(qpx_replica {
            busy: AtomicBool::new(false),
            inner: UnsafeCell::new(ReplicaInner {
                replica,
                queue: VecDeque::new(),
                current: None,
                drained: true,
                poisoned: false,
            }),
        }));
        // Seed a stale error from an earlier call on this thread.
        set_last_error("stale error from earlier call");
        // Invalid input returns invalid argument without poisoning or clearing `drained`.
        assert_eq!(mutate_with::<()>(h, || None, |_, _| Ok(())), QPX_ERR_INVALID_ARGUMENT);
        assert_eq!(mutate_with(h, || Some(()), |_, _| Ok(())), QPX_OK);

        // A panic during input parsing must replace stale LAST_ERROR and poison the handle.
        set_last_error("stale error from earlier call");
        assert_eq!(mutate_with::<()>(h, || panic!("parse boom"), |_, _| Ok(())), QPX_ERR_PANIC);
        let msg = with_last_error(str::to_owned);
        assert_eq!(msg, "internal panic; handle poisoned");
        assert_eq!(mutate_with(h, || Some(()), |_, _| Ok(())), QPX_ERR_POISONED);
        // SAFETY: `h` came from `Box::into_raw` above.
        unsafe { qpx_replica_free(h) };
    }

    #[test]
    fn concurrent_call_returns_concurrent_call_and_releases_on_return() {
        use std::sync::mpsc;

        struct HandlePtr(*mut qpx_replica);
        // SAFETY: test shares the pointer specifically to exercise the atomic busy guard.
        unsafe impl Send for HandlePtr {}

        let cfg = Config::new([1; 16], NodeId(0), vec![NodeId(0)], [1; 32]);
        let replica = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        let h = qpx_replica::from_replica(replica);
        let ptr = HandlePtr(h);

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let t = std::thread::spawn(move || {
            let h = ptr;
            with(h.0, |_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                QPX_OK
            })
        });

        entered_rx.recv().unwrap();
        let mut ci = 0u64;
        // SAFETY: `h` is live while `t` is parked inside `with`.
        assert_eq!(unsafe { crate::qpx_commit_index(h, &mut ci) }, QPX_ERR_CONCURRENT_CALL);
        assert!(with_last_error(|s| s.contains("concurrent")));
        release_tx.send(()).unwrap();
        assert_eq!(t.join().unwrap(), QPX_OK);

        // Busy flag was released via RAII guard, so subsequent calls succeed.
        // SAFETY: `h` is live and idle.
        assert_eq!(unsafe { crate::qpx_commit_index(h, &mut ci) }, QPX_OK);
        // SAFETY: `h` came from `from_replica` above.
        unsafe { qpx_replica_free(h) };
    }
}
