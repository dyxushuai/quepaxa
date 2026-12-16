//! Reading actions: `qpx_poll` and the accessors for the current action's parts.

use quepaxa::{Action, DropReason, OutboundClass};

use crate::{
    QPX_ACTION_COMMIT, QPX_ACTION_COMMITTED, QPX_ACTION_DROPPED, QPX_ACTION_PERSIST, QPX_ACTION_READ_READY,
    QPX_ACTION_RECONFIGURED, QPX_ACTION_RETIRED, QPX_ACTION_SEND, QPX_ACTION_SNAPSHOT_NEEDED,
    QPX_ACTION_UNKNOWN, QPX_DROP_FENCED, QPX_DROP_SUPERSEDED, QPX_DROP_UNRESOLVED, QPX_EMPTY,
    QPX_ERR_INVALID_ARGUMENT, QPX_OK, QPX_OUTBOUND_BULK, QPX_OUTBOUND_CONSENSUS, QPX_OUTBOUND_CONTROL,
    QPX_PERSIST_REPLACE, invalid, qpx_bytes, qpx_replica, valid_mut, with,
};

/// One action. Borrowed fields stay valid until the next `qpx_poll`, any mutating call,
/// or `qpx_replica_free` (pure queries and repeated `qpx_action_*` calls do not
/// invalidate prior borrowed pointers).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct qpx_action {
    /// `QPX_ACTION_*`.
    pub kind: u32,
    /// `QPX_PERSIST_REPLACE`, `QPX_DROP_*`, or `QPX_OUTBOUND_*`.
    pub flags: u32,
    /// Persist id or proposal id.
    pub id: u64,
    /// Slot of a commit, committed, read-ready or snapshot action.
    pub slot: u64,
    /// Destination of a send, or the peer holding a needed snapshot.
    pub peer: u32,
    /// First segment of a send message.
    pub head: qpx_bytes,
    /// Second segment of a send message (empty when contiguous).
    pub tail: qpx_bytes,
    /// Records of a persist, or entries of a commit.
    pub count: usize,
    /// Messages gated on a persist.
    pub then_count: usize,
}

/// A committed entry.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct qpx_entry {
    /// Replica that accepted the proposal.
    pub origin: u32,
    /// Its incarnation at the time.
    pub incarnation: u64,
    /// The proposal id at the origin.
    pub id: u64,
    /// Application bytes.
    pub payload: qpx_bytes,
}

pub(crate) fn outbound_class(c: OutboundClass) -> u32 {
    match c {
        OutboundClass::Control => QPX_OUTBOUND_CONTROL,
        OutboundClass::Consensus => QPX_OUTBOUND_CONSENSUS,
        OutboundClass::Bulk => QPX_OUTBOUND_BULK,
        _ => QPX_OUTBOUND_CONSENSUS,
    }
}

/// Takes the next action into `out`, or returns `QPX_EMPTY`.
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_poll(h: *mut qpx_replica, out: *mut qpx_action) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| {
        h.current = h.queue.pop_front();
        let Some(a) = &h.current else {
            h.drained = true;
            return QPX_EMPTY;
        };
        let mut v = qpx_action {
            kind: 0,
            flags: 0,
            id: 0,
            slot: 0,
            peer: 0,
            head: qpx_bytes::EMPTY,
            tail: qpx_bytes::EMPTY,
            count: 0,
            then_count: 0,
        };
        match a {
            Action::Persist { id, records, then, mode } => {
                v.kind = QPX_ACTION_PERSIST;
                v.id = id.0;
                v.count = records.len();
                v.then_count = then.len();
                v.flags = if mode.is_replace() { QPX_PERSIST_REPLACE } else { 0 };
            }
            Action::Send(o) => {
                v.kind = QPX_ACTION_SEND;
                v.flags = outbound_class(o.class());
                v.peer = o.to.0;
                v.head = qpx_bytes::of(o.frame.head());
                v.tail = qpx_bytes::of(o.frame.tail());
            }
            Action::Commit { slot, entries } => {
                v.kind = QPX_ACTION_COMMIT;
                v.slot = slot.0;
                v.count = entries.len();
            }
            Action::Committed { id, slot } => {
                v.kind = QPX_ACTION_COMMITTED;
                v.id = id.0;
                v.slot = slot.0;
            }
            Action::ReadReady { id, slot } => {
                v.kind = QPX_ACTION_READ_READY;
                v.id = id.0;
                v.slot = slot.0;
            }
            Action::SnapshotNeeded { peer, through } => {
                v.kind = QPX_ACTION_SNAPSHOT_NEEDED;
                v.peer = peer.0;
                v.slot = through.0;
            }
            Action::Reconfigured { epoch, from, members } => {
                v.kind = QPX_ACTION_RECONFIGURED;
                v.id = *epoch;
                v.slot = from.0;
                v.count = members.len();
            }
            Action::Retired { epoch } => {
                v.kind = QPX_ACTION_RETIRED;
                v.id = *epoch;
            }
            Action::Dropped { id, reason } => {
                v.kind = QPX_ACTION_DROPPED;
                v.id = id.0;
                v.flags = match reason {
                    DropReason::Fenced => QPX_DROP_FENCED,
                    DropReason::Superseded => QPX_DROP_SUPERSEDED,
                    DropReason::Unresolved => QPX_DROP_UNRESOLVED,
                    _ => 0,
                };
            }
            _ => {
                v.kind = QPX_ACTION_UNKNOWN;
            }
        }
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(v) };
        QPX_OK
    })
}

/// Record `index` of the current persist action as two borrowed segments (`head` then `tail`).
///
/// # Safety
/// `h` must be a live handle; `out_head` and `out_tail` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_action_record(
    h: *mut qpx_replica,
    index: usize,
    out_head: *mut qpx_bytes,
    out_tail: *mut qpx_bytes,
) -> i32 {
    if !valid_mut(out_head) || !valid_mut(out_tail) {
        return invalid();
    }
    with(h, |h| match &h.current {
        Some(Action::Persist { records, .. }) if index < records.len() => {
            let f = &records[index];
            // SAFETY: checked non-null and aligned; the caller guarantees both are writable.
            unsafe {
                out_head.write(qpx_bytes::of(f.head()));
                out_tail.write(qpx_bytes::of(f.tail()));
            }
            QPX_OK
        }
        _ => QPX_ERR_INVALID_ARGUMENT,
    })
}

/// Message `index` gated on the current persist action as two borrowed segments (`head` then
/// `tail`), and its destination.
///
/// # Safety
/// `h` must be a live handle; `out_peer`, `out_head`, and `out_tail` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_action_then(
    h: *mut qpx_replica,
    index: usize,
    out_peer: *mut u32,
    out_head: *mut qpx_bytes,
    out_tail: *mut qpx_bytes,
) -> i32 {
    if !valid_mut(out_peer) || !valid_mut(out_head) || !valid_mut(out_tail) {
        return invalid();
    }
    with(h, |h| match &h.current {
        Some(Action::Persist { then, .. }) if index < then.len() => {
            let f = &then[index].frame;
            // SAFETY: checked non-null and aligned; the caller guarantees all three are writable.
            unsafe {
                out_peer.write(then[index].to.0);
                out_head.write(qpx_bytes::of(f.head()));
                out_tail.write(qpx_bytes::of(f.tail()));
            }
            QPX_OK
        }
        _ => QPX_ERR_INVALID_ARGUMENT,
    })
}

/// Outbound priority class (`QPX_OUTBOUND_*`) of message `i` gated on the current persist
/// action (ABI 0.13).
///
/// # Safety
/// `h` must be a live handle; `out_class` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_action_then_class(h: *mut qpx_replica, i: usize, out_class: *mut u32) -> i32 {
    if !valid_mut(out_class) {
        return invalid();
    }
    with(h, |h| match &h.current {
        Some(Action::Persist { then, .. }) if i < then.len() => {
            // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
            unsafe { out_class.write(outbound_class(then[i].class())) };
            QPX_OK
        }
        _ => QPX_ERR_INVALID_ARGUMENT,
    })
}

/// Member `i` of the current `QPX_ACTION_RECONFIGURED` action (preferred leaders first).
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_action_member(h: *mut qpx_replica, i: usize, out: *mut u32) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| match &h.current {
        Some(Action::Reconfigured { members, .. }) if i < members.len() => {
            // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
            unsafe { out.write(members[i].0) };
            QPX_OK
        }
        _ => QPX_ERR_INVALID_ARGUMENT,
    })
}

/// Entry `i` of the current commit action.
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_action_entry(h: *mut qpx_replica, i: usize, out: *mut qpx_entry) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| match &h.current {
        Some(Action::Commit { entries, .. }) if i < entries.len() => {
            let e = &entries[i];
            let v = qpx_entry {
                origin: e.origin.0,
                incarnation: e.incarnation,
                id: e.id.0,
                payload: qpx_bytes::of(&e.payload),
            };
            // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
            unsafe { out.write(v) };
            QPX_OK
        }
        _ => QPX_ERR_INVALID_ARGUMENT,
    })
}
