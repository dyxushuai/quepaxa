//! C ABI operations, compaction, and snapshots over [`qpx_replica`].

use std::ptr;
use std::slice;

use quepaxa::{NodeId, PersistId, Replica, Slot, Timestamp};

use crate::handle::{fence_mutate, mutate_out, write_out};
use crate::{
    QPX_BUFFER_TOO_SMALL, QPX_EMPTY, QPX_ERR_NOT_DRAINED, QPX_IGNORED, QPX_OK, byte_slice, bytes_from, code,
    init_replica, invalid, max_slice_len, mutate, mutate_with, qpx_config, qpx_replica, set_last_error,
    valid_const, valid_mut, with,
};

/// Queues a write; its id is written to `out_id`.
///
/// # Safety
/// `h` must be a live handle; `payload` must point to `len` bytes; `out_id` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_propose(
    h: *mut qpx_replica,
    now_ns: u64,
    payload: *const u8,
    len: usize,
    out_id: *mut u64,
) -> i32 {
    // SAFETY: caller upholds `bytes_from` and `out_id` preconditions.
    unsafe {
        mutate_out(
            h,
            out_id,
            || bytes_from(payload, len),
            |r, payload| Ok(r.propose(Timestamp(now_ns), payload)?.0),
        )
    }
}

/// Proposes new membership: `members_len` ids at `members`, with `order_len` ids at
/// `leader_order` as the preferred leaders (0 and null: by id). Its id is written to
/// `out_id` and reported like a proposal's; the change takes effect 64 slots after it is
/// decided (`QPX_ACTION_RECONFIGURED`). `QPX_ERR_RECONFIGURATION_PENDING` while another
/// change has not taken effect. A joining replica runs with the original configuration.
/// To change only the leader order, pass the members in force and the new order. A change
/// computed before another change or a rotation was decided is ignored and reported as
/// `QPX_ACTION_DROPPED` with `QPX_DROP_SUPERSEDED`.
///
/// # Safety
/// `h` must be a live handle; `members` must point to `members_len` ids and `leader_order`
/// to `order_len` ids (either may be null when its length is 0); `out_id` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_propose_reconfiguration(
    h: *mut qpx_replica,
    now_ns: u64,
    members: *const u32,
    members_len: usize,
    leader_order: *const u32,
    order_len: usize,
    out_id: *mut u64,
) -> i32 {
    // SAFETY: caller upholds `ids_from` and `out_id` preconditions.
    unsafe {
        mutate_out(
            h,
            out_id,
            || Some((ids_from(members, members_len)?, ids_from(leader_order, order_len)?)),
            |r, (members, order)| Ok(r.propose_reconfiguration(Timestamp(now_ns), members, order)?.0),
        )
    }
}

/// Proposes a new leader order for the members in force: `leader_order` lists each of them
/// once, the preferred leader first (ABI 0.14).
///
/// # Safety
/// `h` must be a live handle; `leader_order` must point to `order_len` ids (or be null when
/// `order_len` is 0); `out_id` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_propose_leader_order(
    h: *mut qpx_replica,
    now_ns: u64,
    leader_order: *const u32,
    order_len: usize,
    out_id: *mut u64,
) -> i32 {
    // SAFETY: caller upholds `ids_from` and `out_id` preconditions.
    unsafe {
        mutate_out(
            h,
            out_id,
            || ids_from(leader_order, order_len),
            |r, order| Ok(r.propose_leader_order(Timestamp(now_ns), order)?.0),
        )
    }
}

/// # Safety
/// `ptr` must point to `len` readable ids (or `len` must be 0).
pub(crate) unsafe fn ids_from(ptr: *const u32, len: usize) -> Option<Vec<NodeId>> {
    if len == 0 {
        return Some(Vec::new());
    }
    if !valid_const(ptr) || len > max_slice_len::<u32>() {
        return None;
    }
    // SAFETY: checked non-null, aligned for `u32`, and within `isize::MAX` bytes; caller
    // guarantees `len` readable `u32` elements.
    Some(unsafe { slice::from_raw_parts(ptr, len) }.iter().copied().map(NodeId).collect())
}

/// Requests a linearizable read point; its id is written to `out_id`.
/// Ids are opaque unsigned 64-bit values; read ids use the high bit (ABI 0.8).
///
/// # Safety
/// `h` must be a live handle; `out_id` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_read_barrier(h: *mut qpx_replica, now_ns: u64, out_id: *mut u64) -> i32 {
    // SAFETY: caller guarantees `out_id` is writable.
    unsafe { mutate_out(h, out_id, || Some(()), |r, ()| Ok(r.read_barrier(Timestamp(now_ns))?.0)) }
}

/// Feeds a network message exactly as received.
///
/// # Safety
/// `h` must be a live handle; `msg` must point to `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_handle_message(
    h: *mut qpx_replica,
    now_ns: u64,
    msg: *const u8,
    len: usize,
) -> i32 {
    mutate_with(
        h,
        // SAFETY: guaranteed by the caller.
        || unsafe { bytes_from(msg, len) },
        |r, msg| r.handle(Timestamp(now_ns), quepaxa::Input::Message(msg)),
    )
}

/// Reports that every persist up to and including `id` is durable.
///
/// # Safety
/// `h` must be a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_persisted(h: *mut qpx_replica, now_ns: u64, id: u64) -> i32 {
    mutate(h, |r| r.handle(Timestamp(now_ns), quepaxa::Input::Persisted(PersistId(id))))
}

/// Reports that a storage operation failed; the replica permanently fences itself and stops
/// accepting proposals or emitting network sends.
///
/// Recovery: after calling `qpx_storage_failed`, drain remaining actions (which emit
/// `QPX_ACTION_DROPPED` with `QPX_DROP_FENCED` for in-flight proposals), drop the handle, and
/// restart from the last durable records and application snapshot.
///
/// # Safety
/// `h` must be a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_storage_failed(h: *mut qpx_replica, now_ns: u64) -> i32 {
    fence_mutate(h, |r| r.handle(Timestamp(now_ns), quepaxa::Input::StorageFailed))
}

/// Permanently fences the replica, dropping pending proposals and reads and queuing any
/// resulting `QPX_ACTION_DROPPED` actions (ABI 1.2).
///
/// # Safety
/// `h` must be a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_fence(h: *mut qpx_replica) -> i32 {
    fence_mutate(h, |r| {
        r.fence();
        Ok(())
    })
}

/// Fires timers due at `now_ns`.
///
/// # Safety
/// `h` must be a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_handle_timeout(h: *mut qpx_replica, now_ns: u64) -> i32 {
    mutate(h, |r| r.handle_timeout(Timestamp(now_ns)))
}

/// Writes the next timer deadline to `out_ns`, or returns `QPX_EMPTY` if none.
///
/// # Safety
/// `h` must be a live handle; `out_ns` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_next_deadline(h: *mut qpx_replica, out_ns: *mut u64) -> i32 {
    // SAFETY: caller guarantees `out_ns` is writable.
    unsafe { write_out(h, out_ns, |h| h.replica.next_deadline().map(|t| t.0).ok_or(QPX_EMPTY)) }
}

/// Number of contiguous decided slots.
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_commit_index(h: *mut qpx_replica, out: *mut u64) -> i32 {
    // SAFETY: caller guarantees `out` is writable.
    unsafe { write_out(h, out, |h| Ok(h.replica.commit_index())) }
}

/// Copies the replica's core state into `buf`. Two-call pattern: with too small a `cap`
/// it returns `QPX_BUFFER_TOO_SMALL` after writing the needed size to `out_len`.
///
/// Requires `qpx_poll` to be drained to `QPX_EMPTY` first (returns `QPX_ERR_NOT_DRAINED`
/// otherwise) so the captured core state cannot run ahead of un-polled `QPX_ACTION_COMMIT`
/// actions buffered inside the handle.
///
/// # Safety
/// `h` must be a live handle; `buf` writable for `cap` bytes (or null with `cap` 0);
/// `out_len` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_core_state(
    h: *mut qpx_replica,
    buf: *mut u8,
    cap: usize,
    out_len: *mut usize,
) -> i32 {
    if !valid_mut(out_len) || (buf.is_null() && cap > 0) {
        return invalid();
    }
    with(h, |h| {
        if !h.drained {
            set_last_error("actions not drained; drain qpx_poll to QPX_EMPTY before qpx_core_state");
            return QPX_ERR_NOT_DRAINED;
        }
        let state = h.replica.core_state();
        // SAFETY: validated `out_len` and `buf`/`cap` above.
        unsafe { copy_out_bytes(&state, buf, cap, out_len, false) }
    })
}

/// Discards log state up to `through`, snapshotted by the application with `state`.
///
/// Durability ordering: the host MUST durably persist its application snapshot covering
/// `0..=through` (and `state`) BEFORE calling `qpx_compact` and executing the resulting
/// `QPX_ACTION_PERSIST` (`QPX_PERSIST_REPLACE`) action. If replacing the log fails, call
/// `qpx_storage_failed` instead of `qpx_persisted`.
///
/// # Safety
/// `h` must be a live handle; `state` must point to `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_compact(
    h: *mut qpx_replica,
    now_ns: u64,
    through: u64,
    state: *const u8,
    len: usize,
) -> i32 {
    mutate_with(
        h,
        // SAFETY: guaranteed by the caller.
        || unsafe { bytes_from(state, len) },
        |r, state| r.compact(Timestamp(now_ns), Slot(through), state),
    )
}

/// Checks whether a snapshot covering slots up to `through` with `state` is valid and
/// newer than what this replica has already emitted, without mutating the replica or
/// requiring `qpx_poll` to be drained (ABI 1.2).
///
/// # Safety
/// `h` must be a live handle; `state` must point to `len` readable bytes (or be null when
/// `len` is 0); `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_can_install_snapshot(
    h: *mut qpx_replica,
    through: u64,
    state: *const u8,
    len: usize,
    out: *mut bool,
) -> i32 {
    // SAFETY: caller upholds `byte_slice` and `out` preconditions.
    unsafe {
        write_out(h, out, |h| {
            let state = byte_slice(state, len).ok_or_else(invalid)?;
            h.replica.can_install_snapshot(Slot(through), state).map_err(code)
        })
    }
}

/// Adopts a snapshot covering slots up to `through`; `QPX_IGNORED` if the replica already
/// emitted past it (do not rewind the application state in that case).
///
/// Durability ordering: durably persist the received application snapshot BEFORE executing the
/// resulting `QPX_ACTION_PERSIST` (`QPX_PERSIST_REPLACE`) action. On storage failure, call
/// `qpx_storage_failed` and recover without sending `then` messages.
///
/// # Safety
/// `h` must be a live handle; `state` must point to `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_install_snapshot(
    h: *mut qpx_replica,
    now_ns: u64,
    through: u64,
    state: *const u8,
    len: usize,
) -> i32 {
    let mut adopted = true;
    let rc = mutate_with(
        h,
        // SAFETY: guaranteed by the caller.
        || unsafe { bytes_from(state, len) },
        |r, state| {
            adopted = r.install_snapshot(Timestamp(now_ns), Slot(through), state)?;
            Ok(())
        },
    );
    if rc == QPX_OK && !adopted { QPX_IGNORED } else { rc }
}

/// Initializes a replica in a new cluster from a surviving snapshot's `old_core_state`
/// covering slots `0..=through` (ABI 0.14).
///
/// # Safety
/// `cfg` must come from `qpx_config_new`; `old_core_state` must point to `old_core_state_len`
/// readable bytes (or be null when `old_core_state_len` is 0); `out` must be writable. On
/// success `*out` owns a handle to release with `qpx_replica_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_recover_new_cluster(
    cfg: *const qpx_config,
    through: u64,
    old_core_state: *const u8,
    old_core_state_len: usize,
    now_ns: u64,
    out: *mut *mut qpx_replica,
) -> i32 {
    init_replica(cfg, out, |config| {
        // SAFETY: guaranteed by the caller.
        let old_state = unsafe { bytes_from(old_core_state, old_core_state_len) }?;
        Some(Replica::recover_new_cluster(config, Slot(through), old_state, Timestamp(now_ns)))
    })
}

/// Sets how many slots this replica drives concurrently, within `1..=max_in_flight_slots`
/// (ABI 0.13).
///
/// # Safety
/// `h` must be a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_set_in_flight_slots(h: *mut qpx_replica, slots: u32) -> i32 {
    with(h, |h| match h.replica.set_in_flight_slots(slots) {
        Ok(()) => QPX_OK,
        Err(e) => code(e),
    })
}

/// Injects an externally measured physical round-trip time (`rtt_ns`, in nanoseconds) to
/// `peer` observed at `now_ns` (ABI 1.1).
///
/// Does not require actions to be drained and never emits actions; updates local `self -> peer`
/// placement RTT (when `QPX_CONFIG_PLACEMENT` is enabled) and seeds cold request RTT before
/// the first slot completes. Ignores fenced replicas, `peer == self`, and stale timestamps.
///
/// # Safety
/// `h` must be a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_note_peer_rtt(h: *mut qpx_replica, now_ns: u64, peer: u32, rtt_ns: u64) -> i32 {
    with(h, |h| {
        h.replica.note_peer_rtt(Timestamp(now_ns), NodeId(peer), rtt_ns);
        QPX_OK
    })
}

/// Copies `src` into caller-owned `(buf, cap)` using the two-call length-query convention.
///
/// # Safety
/// `out_len` must be aligned and writable; when `cap >= src.len() + usize::from(nul_terminate)`,
/// `buf` must be writable for `src.len() + usize::from(nul_terminate)` bytes.
pub(crate) unsafe fn copy_out_bytes(
    src: &[u8],
    buf: *mut u8,
    cap: usize,
    out_len: *mut usize,
    nul_terminate: bool,
) -> i32 {
    let need = src.len() + usize::from(nul_terminate);
    // SAFETY: caller validated `out_len`.
    unsafe { out_len.write(need) };
    if cap < need {
        return QPX_BUFFER_TOO_SMALL;
    }
    if !src.is_empty() {
        // SAFETY: `cap >= need >= src.len() > 0` implies `buf` is non-null with room.
        unsafe { ptr::copy_nonoverlapping(src.as_ptr(), buf, src.len()) };
    }
    if nul_terminate {
        // SAFETY: `cap >= src.len() + 1` implies room for trailing NUL.
        unsafe { buf.add(src.len()).write(0) };
    }
    QPX_OK
}
