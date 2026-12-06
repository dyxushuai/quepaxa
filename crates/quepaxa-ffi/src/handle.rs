//! Handle lifecycle, panic-guard dispatch, and thread-local last error accessors.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::slice;

use bytes::Bytes;
use quepaxa::{Error, Replica, Timestamp};

use crate::{
    QPX_ERR_INVALID_ARGUMENT, QPX_ERR_NOT_DRAINED, QPX_ERR_PANIC, QPX_ERR_POISONED, QPX_OK, code,
    copy_out_bytes, ffi_guard, invalid, max_slice_len, note, qpx_bytes, qpx_config, qpx_replica,
    set_last_error, valid_const, valid_mut, with_last_error,
};

impl qpx_replica {
    pub(crate) fn from_replica(replica: Replica) -> *mut Self {
        let mut h = Box::new(Self {
            replica,
            queue: std::collections::VecDeque::new(),
            current: None,
            drained: false,
            poisoned: false,
        });
        h.pull();
        h.drained = h.queue.is_empty();
        Box::into_raw(h)
    }

    fn pull(&mut self) {
        let mut out = Vec::new();
        self.replica.poll_actions(&mut out);
        self.queue.extend(out);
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
                // SAFETY: checked non-null and aligned above; caller guarantees it is writable.
                unsafe { out.write(qpx_replica::from_replica(replica)) };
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
        let msg = with_last_error(str::to_owned);
        assert_eq!(msg, "internal panic; handle poisoned");
        assert_eq!(mutate_with(h, || Some(()), |_, _| Ok(())), QPX_ERR_POISONED);
        // SAFETY: `h` came from `Box::into_raw` above.
        unsafe { qpx_replica_free(h) };
    }
}
