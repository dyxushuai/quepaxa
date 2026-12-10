//! C ABI query, header inspection, and member view accessors over [`qpx_replica`].

use std::ptr;

use crate::actions::outbound_class;
use crate::{
    QPX_EMPTY, QPX_ERR_INVALID_ARGUMENT, QPX_OK, byte_slice, ffi_guard, invalid, qpx_replica, set_last_error,
    valid_mut, with,
};

/// Decoded fixed Wire v5 packet header, for multi-group routing without decoding the body.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct qpx_packet_header {
    /// Cluster identifier (with any custom `leader_order` mixed in).
    pub cluster_id: [u8; 16],
    /// Sender's held commit index.
    pub commit_index: u64,
    /// Sender replica id.
    pub from: u32,
    /// Destination replica id (`u32::MAX` when broadcast).
    pub to: u32,
    /// Number of sub-messages carried in this packet (`1..=256`).
    pub msg_count: u16,
    /// Wire protocol version (`5`).
    pub version: u8,
    /// Raw header flags byte (`bit 0 = broadcast`, `bit 1 = has_ext`, `bits 2..3 = outbound class`).
    pub flags: u8,
    /// `1` if the broadcast flag is set, else `0`.
    pub is_broadcast: u8,
    /// Outbound priority class (`QPX_OUTBOUND_CONTROL`, `QPX_OUTBOUND_CONSENSUS`, or `QPX_OUTBOUND_BULK`).
    pub outbound_class: u8,
    /// Reserved alignment padding (zeroed).
    pub reserved: [u8; 2],
    /// Sender's incarnation counter (ABI 1.2).
    pub from_incarnation: u64,
}

/// One member of the epoch in force as this replica sees it, from [`qpx_member`].
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct qpx_member_view {
    /// Member replica id.
    pub id: u32,
    /// `1` if `round_trip_ns` is populated, else `0`.
    pub has_round_trip: u8,
    /// `1` if `committed` is populated, else `0`.
    pub has_committed: u8,
    /// `1` if `last_heard_ns` is populated, else `0`.
    pub has_last_heard: u8,
    /// Reserved alignment padding (zeroed).
    pub reserved: u8,
    /// Smoothed round trip from this replica, in nanoseconds (when `has_round_trip == 1`).
    pub round_trip_ns: u64,
    /// Latest commit index seen from this member (when `has_committed == 1`).
    pub committed: u64,
    /// Timestamp when a message from this member last arrived, in nanoseconds (when `has_last_heard == 1`).
    pub last_heard_ns: u64,
}

/// This replica's current incarnation number (ABI 0.14).
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_incarnation(h: *mut qpx_replica, out: *mut u64) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| {
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(h.replica.incarnation()) };
        QPX_OK
    })
}

/// Number of slots already emitted as `QPX_ACTION_COMMIT` or covered by an installed snapshot
/// (ABI 0.14).
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_emitted_index(h: *mut qpx_replica, out: *mut u64) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| {
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(h.replica.emitted_index()) };
        QPX_OK
    })
}

/// Copies this replica's 16-byte wire `cluster_id` (including any custom `leader_order`) into
/// `out_id` (ABI 0.14).
///
/// # Safety
/// `h` must be a live handle; `out_id` must be writable for 16 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_wire_cluster_id(h: *mut qpx_replica, out_id: *mut u8) -> i32 {
    if !valid_mut(out_id) {
        return invalid();
    }
    with(h, |h| {
        let id = h.replica.wire_cluster_id();
        // SAFETY: `out_id` is non-null (`u8` alignment 1); caller guarantees 16 writable bytes.
        unsafe { ptr::copy_nonoverlapping(id.as_ptr(), out_id, 16) };
        QPX_OK
    })
}

/// Inspects a Wire v5 packet prefix without allocating or decoding sub-messages (ABI 0.14).
///
/// Returns `QPX_OK` on a valid Wire v5 header, `QPX_EMPTY` on a short, non-Wire-v5, or
/// malformed prefix, or `QPX_ERR_INVALID_ARGUMENT` on invalid pointers/length.
///
/// # Safety
/// `bytes` must point to `len` readable bytes (or be null when `len` is 0); `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_peek_header(bytes: *const u8, len: usize, out: *mut qpx_packet_header) -> i32 {
    ffi_guard(|| {
        if !valid_mut(out) {
            return invalid();
        }
        // SAFETY: caller guarantees `bytes` points to `len` readable bytes (or `len == 0`).
        let Some(slice) = (unsafe { byte_slice(bytes, len) }) else {
            return invalid();
        };
        let Some(hdr) = quepaxa::peek_header(slice) else {
            return QPX_EMPTY;
        };
        let view = qpx_packet_header {
            cluster_id: hdr.cluster_id,
            commit_index: hdr.commit_index,
            from: hdr.from.0,
            to: hdr.to.0,
            msg_count: hdr.msg_count,
            version: hdr.version,
            flags: hdr.flags,
            is_broadcast: u8::from(hdr.is_broadcast()),
            outbound_class: outbound_class(hdr.class()) as u8,
            reserved: [0; 2],
            from_incarnation: hdr.from_incarnation,
        };
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(view) };
        QPX_OK
    })
}

/// Number of voting members in the epoch in force at the committed prefix (ABI 0.14).
///
/// # Safety
/// `h` must be a live handle; `out_count` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_members_count(h: *mut qpx_replica, out_count: *mut usize) -> i32 {
    if !valid_mut(out_count) {
        return invalid();
    }
    with(h, |h| {
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out_count.write(h.replica.members().len()) };
        QPX_OK
    })
}

/// Reads member `index` of the epoch in force at the committed prefix (in leader order) into
/// `out` (ABI 0.14).
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_member(h: *mut qpx_replica, index: usize, out: *mut qpx_member_view) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| {
        let members = h.replica.members();
        let Some(m) = members.get(index) else {
            set_last_error(&format!("member index {index} out of bounds (count {})", members.len()));
            return QPX_ERR_INVALID_ARGUMENT;
        };
        let view = qpx_member_view {
            id: m.id.0,
            has_round_trip: u8::from(m.round_trip.is_some()),
            has_committed: u8::from(m.committed.is_some()),
            has_last_heard: u8::from(m.last_heard.is_some()),
            reserved: 0,
            round_trip_ns: m.round_trip.unwrap_or(0),
            committed: m.committed.unwrap_or(0),
            last_heard_ns: m.last_heard.map_or(0, |t| t.0),
        };
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(view) };
        QPX_OK
    })
}

/// Whether this replica has no pending work, undrained actions, in-flight durability writes,
/// active timers, or unemitted commits, and can sleep until the next external call (ABI 1.1).
///
/// Writes `1` to `out_idle` when `qpx_poll` has been drained (`QPX_EMPTY`) and
/// `Replica::is_idle` is true (in which case `qpx_next_deadline` returns `QPX_EMPTY`), or `0`
/// otherwise (including when fenced).
///
/// # Safety
/// `h` must be a live handle; `out_idle` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_is_idle(h: *mut qpx_replica, out_idle: *mut u8) -> i32 {
    if !valid_mut(out_idle) {
        return invalid();
    }
    with(h, |h| {
        let idle = u8::from(h.drained && h.replica.is_idle());
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out_idle.write(idle) };
        QPX_OK
    })
}

/// Whether this replica is a voting member of the epoch in force at the committed prefix
/// (ABI 1.2).
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_is_member(h: *mut qpx_replica, out: *mut bool) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| {
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(h.replica.is_member()) };
        QPX_OK
    })
}
