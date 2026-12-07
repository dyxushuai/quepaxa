//! C ABI operations, compaction/snapshots, and metrics over [`qpx_replica`].

use std::ptr;
use std::slice;

use quepaxa::{NodeId, PersistId, Replica, Slot, Timestamp};

use crate::{
    QPX_BUFFER_TOO_SMALL, QPX_EMPTY, QPX_ERR_INVALID_ARGUMENT, QPX_IGNORED, QPX_OK, bytes_from, code,
    ffi_guard, invalid, max_slice_len, mutate, mutate_with, qpx_config, qpx_replica, set_last_error,
    valid_const, valid_mut, with,
};

/// Network messages rejected (malformed, foreign or from non-members).
pub const QPX_METRIC_MESSAGES_REJECTED: u32 = 1;
/// Record requests re-sent.
pub const QPX_METRIC_RETRANSMITS: u32 = 2;
/// Catch-up requests re-sent.
pub const QPX_METRIC_CATCH_UP_RETRIES: u32 = 3;
/// Slots learned as decided.
pub const QPX_METRIC_SLOTS_DECIDED: u32 = 4;
/// Own decisions on the leader fast path.
pub const QPX_METRIC_FAST_PATH_DECISIONS: u32 = 5;
/// Decided batches that failed to decode.
pub const QPX_METRIC_CORRUPT_BATCHES: u32 = 6;
/// Batches forwarded to the leader.
pub const QPX_METRIC_FORWARDED: u32 = 7;
/// Own entries proposed directly after the leader was too slow.
pub const QPX_METRIC_HEDGED: u32 = 8;
/// Gauge: decided slots held in memory.
pub const QPX_METRIC_RETAINED_SLOTS: u32 = 9;
/// Gauge: recorder registers held in memory.
pub const QPX_METRIC_LIVE_REGISTERS: u32 = 10;
/// Times this replica stepped aside because a write waited too long on its disk.
pub const QPX_METRIC_STEPPED_ASIDE: u32 = 11;
/// Times this replica suspected the member it hands entries to of being silent (ABI 0.10).
pub const QPX_METRIC_SUSPICIONS: u32 = 12;
/// Leader-order changes leader placement proposed from this replica (ABI 0.10).
pub const QPX_METRIC_PLACEMENT_MOVES: u32 = 13;
/// Gauge: membership epoch in force (ABI 0.10).
pub const QPX_METRIC_EPOCH: u32 = 14;
/// Gauge: this replica's position in the leader order in force, 0 when it leads (ABI 0.10).
pub const QPX_METRIC_LEADER_POSITION: u32 = 15;
/// Data batches sent to members as their origin, one per member (ABI 0.11).
pub const QPX_METRIC_DATA_SENT: u32 = 16;
/// Data batches asked of a holder (ABI 0.11).
pub const QPX_METRIC_FETCHES: u32 = 17;
/// Data-batch fetches retried on the next holder (ABI 0.11).
pub const QPX_METRIC_FETCH_RETRIES: u32 = 18;
/// Data batches served to a fetching member (ABI 0.11).
pub const QPX_METRIC_FETCHES_SERVED: u32 = 19;
/// Record requests held back until referenced content arrived (ABI 0.11).
pub const QPX_METRIC_PARKED_REQUESTS: u32 = 20;
/// Gauge: active in-flight slot limit (ABI 0.12).
pub const QPX_METRIC_IN_FLIGHT_SLOTS: u32 = 21;
/// Times the online pipeline tuner adjusted `in_flight_slots` (ABI 0.12).
pub const QPX_METRIC_PIPELINE_ADJUSTMENTS: u32 = 22;
/// Hedges emitted only because 4 · `hedge_max` elapsed since the forward (ABI 0.13).
pub const QPX_METRIC_HEDGES_AT_BOUND: u32 = 23;
/// Forwards sent again because the target had not acknowledged them (ABI 0.13).
pub const QPX_METRIC_FORWARD_RESENDS: u32 = 24;
/// Bytes of entries carried by resent forwards (ABI 0.13).
pub const QPX_METRIC_FORWARD_RESENT_BYTES: u32 = 25;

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
    if !valid_mut(out_id) {
        return invalid();
    }
    mutate_with(
        h,
        // SAFETY: guaranteed by the caller.
        || unsafe { bytes_from(payload, len) },
        |r, payload| {
            let id = r.propose(Timestamp(now_ns), payload)?;
            // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
            unsafe { out_id.write(id.0) };
            Ok(())
        },
    )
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
    if !valid_mut(out_id) {
        return invalid();
    }
    mutate_with(
        h,
        // SAFETY: guaranteed by the caller.
        || Some((unsafe { ids_from(members, members_len) }?, unsafe { ids_from(leader_order, order_len) }?)),
        |r, (members, order)| {
            let id = r.propose_reconfiguration(Timestamp(now_ns), members, order)?;
            // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
            unsafe { out_id.write(id.0) };
            Ok(())
        },
    )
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
    if !valid_mut(out_id) {
        return invalid();
    }
    mutate_with(
        h,
        // SAFETY: guaranteed by the caller.
        || unsafe { ids_from(leader_order, order_len) },
        |r, order| {
            let id = r.propose_leader_order(Timestamp(now_ns), order)?;
            // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
            unsafe { out_id.write(id.0) };
            Ok(())
        },
    )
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
    if !valid_mut(out_id) {
        return invalid();
    }
    mutate(h, |r| {
        let id = r.read_barrier(Timestamp(now_ns))?;
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out_id.write(id.0) };
        Ok(())
    })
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

/// Reports that persist `id` failed; the replica fences itself.
///
/// # Safety
/// `h` must be a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_storage_failed(h: *mut qpx_replica, now_ns: u64, id: u64) -> i32 {
    mutate(h, |r| r.handle(Timestamp(now_ns), quepaxa::Input::StorageFailed(PersistId(id))))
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
    if !valid_mut(out_ns) {
        return invalid();
    }
    with(h, |h| match h.replica.next_deadline() {
        Some(Timestamp(t)) => {
            // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
            unsafe { out_ns.write(t) };
            QPX_OK
        }
        None => QPX_EMPTY,
    })
}

/// Number of contiguous decided slots.
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_commit_index(h: *mut qpx_replica, out: *mut u64) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| {
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(h.replica.commit_index()) };
        QPX_OK
    })
}

/// Copies the replica's core state into `buf`. Two-call pattern: with too small a `cap`
/// it returns `QPX_BUFFER_TOO_SMALL` after writing the needed size to `out_len`.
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
        let state = h.replica.core_state();
        // SAFETY: validated `out_len` and `buf`/`cap` above.
        unsafe { copy_out_bytes(&state, buf, cap, out_len, false) }
    })
}

/// Discards log state up to `through`, snapshotted by the application with `state`.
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

/// Adopts a snapshot covering slots up to `through`; `QPX_IGNORED` if the replica already
/// emitted past it (do not rewind the application state in that case).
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
    ffi_guard(|| {
        if !valid_mut(out) || !valid_const(cfg) {
            return invalid();
        }
        // SAFETY: checked non-null and aligned; guaranteed live by the caller.
        let Some(cfg) = (unsafe { cfg.as_ref() }) else { return invalid() };
        // SAFETY: guaranteed by the caller.
        let Some(old_state) = (unsafe { bytes_from(old_core_state, old_core_state_len) }) else {
            return invalid();
        };
        match Replica::recover_new_cluster(cfg.config.clone(), Slot(through), old_state, Timestamp(now_ns)) {
            Ok(replica) => {
                // SAFETY: checked non-null and aligned above; caller guarantees it is writable.
                unsafe { out.write(qpx_replica::from_replica(replica)) };
                QPX_OK
            }
            Err(e) => code(e),
        }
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

/// Reads counter or gauge `metric` (`QPX_METRIC_*`, see the Rust `Metrics`) into `out`; an
/// unknown metric is `QPX_ERR_INVALID_ARGUMENT`.
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_metric(h: *mut qpx_replica, metric: u32, out: *mut u64) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| {
        let m = h.replica.metrics();
        let v = match metric {
            QPX_METRIC_MESSAGES_REJECTED => m.messages_rejected,
            QPX_METRIC_RETRANSMITS => m.retransmits,
            QPX_METRIC_CATCH_UP_RETRIES => m.catch_up_retries,
            QPX_METRIC_SLOTS_DECIDED => m.slots_decided,
            QPX_METRIC_FAST_PATH_DECISIONS => m.fast_path_decisions,
            QPX_METRIC_CORRUPT_BATCHES => m.corrupt_batches,
            QPX_METRIC_FORWARDED => m.forwarded,
            QPX_METRIC_HEDGED => m.hedged,
            QPX_METRIC_RETAINED_SLOTS => m.retained_slots,
            QPX_METRIC_LIVE_REGISTERS => m.live_registers,
            QPX_METRIC_STEPPED_ASIDE => m.stepped_aside,
            QPX_METRIC_SUSPICIONS => m.suspicions,
            QPX_METRIC_PLACEMENT_MOVES => m.placement_moves,
            QPX_METRIC_EPOCH => m.epoch,
            QPX_METRIC_LEADER_POSITION => m.leader_position,
            QPX_METRIC_DATA_SENT => m.data_sent,
            QPX_METRIC_FETCHES => m.fetches,
            QPX_METRIC_FETCH_RETRIES => m.fetch_retries,
            QPX_METRIC_FETCHES_SERVED => m.fetches_served,
            QPX_METRIC_PARKED_REQUESTS => m.parked_requests,
            QPX_METRIC_IN_FLIGHT_SLOTS => m.in_flight_slots,
            QPX_METRIC_PIPELINE_ADJUSTMENTS => m.pipeline_adjustments,
            QPX_METRIC_HEDGES_AT_BOUND => m.hedges_at_bound,
            QPX_METRIC_FORWARD_RESENDS => m.forward_resends,
            QPX_METRIC_FORWARD_RESENT_BYTES => m.forward_resent_bytes,
            _ => {
                set_last_error(&format!("unknown metric {metric}"));
                return QPX_ERR_INVALID_ARGUMENT;
            }
        };
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(v) };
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
