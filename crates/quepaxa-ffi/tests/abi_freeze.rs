//! C11 ABI freeze checks and ABI 1.2 contract tests (`QPX_CONFIG_*`, explicit bootstrap,
//! `QPX_ACTION_UNKNOWN`, `QPX_ERR_CONCURRENT_CALL`, and borrowed pointer lifetimes).
#![expect(clippy::undocumented_unsafe_blocks, reason = "integration test exercises the raw C ABI directly")]

use std::mem::{align_of, offset_of, size_of};
use std::ptr;

use quepaxa_ffi::*;

fn new_config(id: u32, members: &[u32]) -> *mut qpx_config {
    let mut cfg = ptr::null_mut();
    let seed = [id as u8 + 11; 32];
    let rc = unsafe {
        qpx_config_new(
            b"abi-freeze-tests".as_ptr(),
            id,
            members.as_ptr(),
            members.len(),
            seed.as_ptr(),
            &mut cfg,
        )
    };
    assert_eq!(rc, QPX_OK);
    cfg
}

fn empty_action() -> qpx_action {
    qpx_action {
        kind: 0,
        flags: 0,
        id: 0,
        slot: 0,
        peer: 0,
        head: qpx_bytes { ptr: ptr::null(), len: 0 },
        tail: qpx_bytes { ptr: ptr::null(), len: 0 },
        count: 0,
        then_count: 0,
    }
}

fn last_error() -> String {
    let mut len = 0;
    assert_eq!(unsafe { qpx_last_error(ptr::null_mut(), 0, &mut len) }, QPX_BUFFER_TOO_SMALL);
    let mut buf = vec![0u8; len];
    assert_eq!(unsafe { qpx_last_error(buf.as_mut_ptr().cast(), len, &mut len) }, QPX_OK);
    std::ffi::CStr::from_bytes_with_nul(&buf).unwrap().to_string_lossy().into_owned()
}

#[test]
fn rust_abi_1_2_layout_and_constants_are_frozen() {
    assert_eq!((QPX_ABI_VERSION_MAJOR, QPX_ABI_VERSION_MINOR), (1, 2));
    assert_eq!(qpx_abi_version(), 0x0001_0002);
    assert_eq!(QPX_ACTION_UNKNOWN, 10);
    assert_eq!(QPX_ERR_CONCURRENT_CALL, -12);
    assert_eq!(QPX_CONFIG_FOLLOW_INTERVAL_NS, 14);
    assert_eq!(QPX_CONFIG_PROBE_PEER_RTT, 15);
    assert_eq!(QPX_CONFIG_MAX_OUTSTANDING_BYTES, 17);
    assert_eq!(QPX_CONFIG_OPTION_IDS.len(), 16);
    assert_eq!(QPX_METRIC_IDS.len(), 25);

    assert_eq!(size_of::<qpx_packet_header>(), 48);
    assert_eq!(align_of::<qpx_packet_header>(), align_of::<u64>());
    assert_eq!(offset_of!(qpx_packet_header, cluster_id), 0);
    assert_eq!(offset_of!(qpx_packet_header, commit_index), 16);
    assert_eq!(offset_of!(qpx_packet_header, from), 24);
    assert_eq!(offset_of!(qpx_packet_header, to), 28);
    assert_eq!(offset_of!(qpx_packet_header, msg_count), 32);
    assert_eq!(offset_of!(qpx_packet_header, version), 34);
    assert_eq!(offset_of!(qpx_packet_header, flags), 35);
    assert_eq!(offset_of!(qpx_packet_header, is_broadcast), 36);
    assert_eq!(offset_of!(qpx_packet_header, outbound_class), 37);
    assert_eq!(offset_of!(qpx_packet_header, reserved), 38);
    assert_eq!(offset_of!(qpx_packet_header, from_incarnation), 40);

    assert_eq!(size_of::<qpx_member_view>(), 32);
    assert_eq!(align_of::<qpx_member_view>(), align_of::<u64>());
    assert_eq!(offset_of!(qpx_member_view, id), 0);
    assert_eq!(offset_of!(qpx_member_view, has_round_trip), 4);
    assert_eq!(offset_of!(qpx_member_view, has_committed), 5);
    assert_eq!(offset_of!(qpx_member_view, has_last_heard), 6);
    assert_eq!(offset_of!(qpx_member_view, reserved), 7);
    assert_eq!(offset_of!(qpx_member_view, round_trip_ns), 8);
    assert_eq!(offset_of!(qpx_member_view, committed), 16);
    assert_eq!(offset_of!(qpx_member_view, last_heard_ns), 24);

    if cfg!(target_pointer_width = "64") {
        assert_eq!(size_of::<qpx_bytes>(), 16);
        assert_eq!(offset_of!(qpx_bytes, ptr), 0);
        assert_eq!(offset_of!(qpx_bytes, len), 8);

        assert_eq!(size_of::<qpx_action>(), 80);
        assert_eq!(offset_of!(qpx_action, kind), 0);
        assert_eq!(offset_of!(qpx_action, flags), 4);
        assert_eq!(offset_of!(qpx_action, id), 8);
        assert_eq!(offset_of!(qpx_action, slot), 16);
        assert_eq!(offset_of!(qpx_action, peer), 24);
        assert_eq!(offset_of!(qpx_action, head), 32);
        assert_eq!(offset_of!(qpx_action, tail), 48);
        assert_eq!(offset_of!(qpx_action, count), 64);
        assert_eq!(offset_of!(qpx_action, then_count), 72);

        assert_eq!(size_of::<qpx_entry>(), 40);
        assert_eq!(offset_of!(qpx_entry, origin), 0);
        assert_eq!(offset_of!(qpx_entry, incarnation), 8);
        assert_eq!(offset_of!(qpx_entry, id), 16);
        assert_eq!(offset_of!(qpx_entry, payload), 24);
    }
}

#[cfg(not(miri))]
#[test]
fn c11_static_asserts_freeze_structs_and_constants() {
    use std::fs;
    use std::path::PathBuf;
    use std::process::Command;

    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let include_dir = crate_dir.join("include");
    let c_src = r#"
#include <stddef.h>
#include <stdint.h>
#include "quepaxa.h"

_Static_assert(QPX_ABI_VERSION_MAJOR == 1, "major");
_Static_assert(QPX_ABI_VERSION_MINOR == 2, "minor");

_Static_assert(QPX_OK == 0, "QPX_OK");
_Static_assert(QPX_EMPTY == 1, "QPX_EMPTY");
_Static_assert(QPX_BUFFER_TOO_SMALL == 2, "QPX_BUFFER_TOO_SMALL");
_Static_assert(QPX_IGNORED == 3, "QPX_IGNORED");
_Static_assert(QPX_ERR_INVALID_ARGUMENT == -1, "QPX_ERR_INVALID_ARGUMENT");
_Static_assert(QPX_ERR_INVALID_CONFIG == -2, "QPX_ERR_INVALID_CONFIG");
_Static_assert(QPX_ERR_CORRUPT_RECORD == -3, "QPX_ERR_CORRUPT_RECORD");
_Static_assert(QPX_ERR_BUSY == -4, "QPX_ERR_BUSY");
_Static_assert(QPX_ERR_PAYLOAD_TOO_LARGE == -5, "QPX_ERR_PAYLOAD_TOO_LARGE");
_Static_assert(QPX_ERR_FENCED == -6, "QPX_ERR_FENCED");
_Static_assert(QPX_ERR_NOT_DRAINED == -7, "QPX_ERR_NOT_DRAINED");
_Static_assert(QPX_ERR_UNKNOWN_PERSIST_ID == -8, "QPX_ERR_UNKNOWN_PERSIST_ID");
_Static_assert(QPX_ERR_INVALID_CORE_STATE == -9, "QPX_ERR_INVALID_CORE_STATE");
_Static_assert(QPX_ERR_RECONFIGURATION_PENDING == -10, "QPX_ERR_RECONFIGURATION_PENDING");
_Static_assert(QPX_ERR_REQUEST_ID_EXHAUSTED == -11, "QPX_ERR_REQUEST_ID_EXHAUSTED");
_Static_assert(QPX_ERR_CONCURRENT_CALL == -12, "QPX_ERR_CONCURRENT_CALL");
_Static_assert(QPX_ERR_PANIC == -100, "QPX_ERR_PANIC");
_Static_assert(QPX_ERR_POISONED == -101, "QPX_ERR_POISONED");

_Static_assert(QPX_ACTION_PERSIST == 1, "QPX_ACTION_PERSIST");
_Static_assert(QPX_ACTION_SEND == 2, "QPX_ACTION_SEND");
_Static_assert(QPX_ACTION_COMMIT == 3, "QPX_ACTION_COMMIT");
_Static_assert(QPX_ACTION_COMMITTED == 4, "QPX_ACTION_COMMITTED");
_Static_assert(QPX_ACTION_READ_READY == 5, "QPX_ACTION_READ_READY");
_Static_assert(QPX_ACTION_SNAPSHOT_NEEDED == 6, "QPX_ACTION_SNAPSHOT_NEEDED");
_Static_assert(QPX_ACTION_DROPPED == 7, "QPX_ACTION_DROPPED");
_Static_assert(QPX_ACTION_RECONFIGURED == 8, "QPX_ACTION_RECONFIGURED");
_Static_assert(QPX_ACTION_RETIRED == 9, "QPX_ACTION_RETIRED");
_Static_assert(QPX_ACTION_UNKNOWN == 10, "QPX_ACTION_UNKNOWN");

_Static_assert(QPX_PERSIST_REPLACE == 1, "QPX_PERSIST_REPLACE");
_Static_assert(QPX_DROP_FENCED == 1, "QPX_DROP_FENCED");
_Static_assert(QPX_DROP_SUPERSEDED == 2, "QPX_DROP_SUPERSEDED");
_Static_assert(QPX_DROP_UNRESOLVED == 3, "QPX_DROP_UNRESOLVED");
_Static_assert(QPX_OUTBOUND_CONTROL == 1, "QPX_OUTBOUND_CONTROL");
_Static_assert(QPX_OUTBOUND_CONSENSUS == 2, "QPX_OUTBOUND_CONSENSUS");
_Static_assert(QPX_OUTBOUND_BULK == 3, "QPX_OUTBOUND_BULK");

_Static_assert(QPX_CONFIG_MAX_BATCH_BYTES == 1, "cfg 1");
_Static_assert(QPX_CONFIG_MAX_MESSAGE_BYTES == 2, "cfg 2");
_Static_assert(QPX_CONFIG_MAX_IN_FLIGHT_SLOTS == 3, "cfg 3");
_Static_assert(QPX_CONFIG_MAX_OUTSTANDING_PROPOSALS == 4, "cfg 4");
_Static_assert(QPX_CONFIG_RETRANSMIT_INTERVAL_NS == 5, "cfg 5");
_Static_assert(QPX_CONFIG_HEDGE_MIN_NS == 6, "cfg 6");
_Static_assert(QPX_CONFIG_HEDGE_MAX_NS == 7, "cfg 7");
_Static_assert(QPX_CONFIG_PLACEMENT == 8, "cfg 8");
_Static_assert(QPX_CONFIG_PLACEMENT_SUSTAIN_NS == 9, "cfg 9");
_Static_assert(QPX_CONFIG_PLACEMENT_HOLD_NS == 10, "cfg 10");
_Static_assert(QPX_CONFIG_INLINE_BATCH_BYTES == 11, "cfg 11");
_Static_assert(QPX_CONFIG_TUNE_IN_FLIGHT_SLOTS == 12, "cfg 12");
_Static_assert(QPX_CONFIG_CONTENT_CACHE_BYTES == 13, "cfg 13");
_Static_assert(QPX_CONFIG_FOLLOW_INTERVAL_NS == 14, "cfg 14");
_Static_assert(QPX_CONFIG_PROBE_PEER_RTT == 15, "cfg 15");
_Static_assert(QPX_CONFIG_MAX_OUTSTANDING_BYTES == 17, "cfg 17");

_Static_assert(QPX_METRIC_MESSAGES_REJECTED == 1, "metric 1");
_Static_assert(QPX_METRIC_FORWARD_RESENT_BYTES == 25, "metric 25");

_Static_assert(sizeof(qpx_packet_header) == 48, "hdr size");
_Static_assert(offsetof(qpx_packet_header, cluster_id) == 0, "hdr.cluster_id");
_Static_assert(offsetof(qpx_packet_header, commit_index) == 16, "hdr.commit_index");
_Static_assert(offsetof(qpx_packet_header, from) == 24, "hdr.from");
_Static_assert(offsetof(qpx_packet_header, to) == 28, "hdr.to");
_Static_assert(offsetof(qpx_packet_header, msg_count) == 32, "hdr.msg_count");
_Static_assert(offsetof(qpx_packet_header, version) == 34, "hdr.version");
_Static_assert(offsetof(qpx_packet_header, flags) == 35, "hdr.flags");
_Static_assert(offsetof(qpx_packet_header, is_broadcast) == 36, "hdr.is_broadcast");
_Static_assert(offsetof(qpx_packet_header, outbound_class) == 37, "hdr.outbound_class");
_Static_assert(offsetof(qpx_packet_header, reserved) == 38, "hdr.reserved");
_Static_assert(offsetof(qpx_packet_header, from_incarnation) == 40, "hdr.from_incarnation");

_Static_assert(sizeof(qpx_member_view) == 32, "mv size");
_Static_assert(offsetof(qpx_member_view, id) == 0, "mv.id");
_Static_assert(offsetof(qpx_member_view, has_round_trip) == 4, "mv.has_round_trip");
_Static_assert(offsetof(qpx_member_view, has_committed) == 5, "mv.has_committed");
_Static_assert(offsetof(qpx_member_view, has_last_heard) == 6, "mv.has_last_heard");
_Static_assert(offsetof(qpx_member_view, reserved) == 7, "mv.reserved");
_Static_assert(offsetof(qpx_member_view, round_trip_ns) == 8, "mv.round_trip_ns");
_Static_assert(offsetof(qpx_member_view, committed) == 16, "mv.committed");
_Static_assert(offsetof(qpx_member_view, last_heard_ns) == 24, "mv.last_heard_ns");

#if UINTPTR_MAX == UINT64_MAX
_Static_assert(sizeof(qpx_bytes) == 16, "bytes size");
_Static_assert(offsetof(qpx_bytes, ptr) == 0, "bytes.ptr");
_Static_assert(offsetof(qpx_bytes, len) == 8, "bytes.len");

_Static_assert(sizeof(qpx_action) == 80, "action size");
_Static_assert(offsetof(qpx_action, kind) == 0, "action.kind");
_Static_assert(offsetof(qpx_action, flags) == 4, "action.flags");
_Static_assert(offsetof(qpx_action, id) == 8, "action.id");
_Static_assert(offsetof(qpx_action, slot) == 16, "action.slot");
_Static_assert(offsetof(qpx_action, peer) == 24, "action.peer");
_Static_assert(offsetof(qpx_action, head) == 32, "action.head");
_Static_assert(offsetof(qpx_action, tail) == 48, "action.tail");
_Static_assert(offsetof(qpx_action, count) == 64, "action.count");
_Static_assert(offsetof(qpx_action, then_count) == 72, "action.then_count");

_Static_assert(sizeof(qpx_entry) == 40, "entry size");
_Static_assert(offsetof(qpx_entry, origin) == 0, "entry.origin");
_Static_assert(offsetof(qpx_entry, incarnation) == 8, "entry.incarnation");
_Static_assert(offsetof(qpx_entry, id) == 16, "entry.id");
_Static_assert(offsetof(qpx_entry, payload) == 24, "entry.payload");
#endif

int main(void) { return 0; }
"#;

    let mut c_path = std::env::temp_dir();
    c_path.push(format!("quepaxa_abi_freeze_{}.c", std::process::id()));
    let mut bin_path = std::env::temp_dir();
    bin_path.push(format!("quepaxa_abi_freeze_{}.out", std::process::id()));
    fs::write(&c_path, c_src).expect("write C11 static_assert source");

    let cc = std::env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let out = Command::new(&cc)
        .args(["-std=c11", "-Wall", "-Wextra", "-Werror", "-I"])
        .arg(&include_dir)
        .arg(&c_path)
        .arg("-o")
        .arg(&bin_path)
        .output()
        .expect("invoke C11 compiler");
    let _ = fs::remove_file(&c_path);
    assert!(
        out.status.success(),
        "C11 _Static_assert compile failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let run = Command::new(&bin_path).status().expect("run C11 freeze binary");
    let _ = fs::remove_file(&bin_path);
    assert!(run.success());
}

#[test]
fn replica_new_rejects_empty_durable_and_bootstrap_starts_genesis() {
    let members = [0u32];
    // qpx_replica_new rejects n_records == 0 to guard against silent amnesia restarts.
    let cfg = new_config(0, &members);
    let mut h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_new(cfg, ptr::null(), 0, 0, &mut h) }, QPX_ERR_INVALID_CONFIG);
    assert!(h.is_null());
    assert!(last_error().contains("bootstrap"), "{}", last_error());

    // Former QPX_CONFIG_BOOTSTRAP (16) is no longer a valid config option.
    assert_eq!(unsafe { qpx_config_set(cfg, 16, 1) }, QPX_ERR_INVALID_ARGUMENT);

    // Invalid pointers on qpx_replica_bootstrap are rejected cleanly.
    assert_eq!(unsafe { qpx_replica_bootstrap(ptr::null(), 0, &mut h) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);

    // qpx_replica_bootstrap creates incarnation 1 from empty storage and emits startup Persist.
    assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, &mut h) }, QPX_OK);

    let mut records = Vec::new();
    let mut act = empty_action();
    while unsafe { qpx_poll(h, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_PERSIST {
            for k in 0..act.count {
                let (mut head, mut tail) =
                    (qpx_bytes { ptr: ptr::null(), len: 0 }, qpx_bytes { ptr: ptr::null(), len: 0 });
                assert_eq!(unsafe { qpx_action_record(h, k, &mut head, &mut tail) }, QPX_OK);
                let mut rec = Vec::with_capacity(head.len + tail.len);
                if head.len > 0 {
                    rec.extend_from_slice(unsafe { std::slice::from_raw_parts(head.ptr, head.len) });
                }
                if tail.len > 0 {
                    rec.extend_from_slice(unsafe { std::slice::from_raw_parts(tail.ptr, tail.len) });
                }
                records.push(rec);
            }
        }
    }
    assert!(!records.is_empty());
    unsafe { qpx_replica_free(h) };

    let raw_recs: Vec<qpx_bytes> =
        records.iter().map(|b| qpx_bytes { ptr: b.as_ptr(), len: b.len() }).collect();

    // qpx_replica_new recovers from durable records and advances incarnation to 2.
    let mut rec_h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_new(cfg, raw_recs.as_ptr(), raw_recs.len(), 0, &mut rec_h) }, QPX_OK);
    let mut inc = 0u64;
    assert_eq!(unsafe { qpx_incarnation(rec_h, &mut inc) }, QPX_OK);
    assert_eq!(inc, 2);
    unsafe { qpx_replica_free(rec_h) };
    unsafe { qpx_config_free(cfg) };
}

#[test]
fn follow_interval_and_probe_peer_rtt_options_take_effect() {
    let members = [0u32, 1, 2];

    // Non-voting observer (id=99) without follow_interval has no background timer after startup persist.
    let obs_off = new_config(99, &members);
    let mut h_off = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(obs_off, 0, &mut h_off) }, QPX_OK);
    unsafe { qpx_config_free(obs_off) };
    let mut is_mem = true;
    assert_eq!(unsafe { qpx_is_member(h_off, &mut is_mem) }, QPX_OK);
    assert!(!is_mem, "observer id=99 must report qpx_is_member == false");
    let mut act = empty_action();
    let mut pid = None;
    while unsafe { qpx_poll(h_off, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_PERSIST {
            pid = Some(act.id);
        }
    }
    assert_eq!(unsafe { qpx_persisted(h_off, 0, pid.unwrap()) }, QPX_OK);
    while unsafe { qpx_poll(h_off, &mut act) } == QPX_OK {}
    let mut dl = 0u64;
    assert_eq!(unsafe { qpx_next_deadline(h_off, &mut dl) }, QPX_EMPTY);
    unsafe { qpx_replica_free(h_off) };

    // With QPX_CONFIG_FOLLOW_INTERVAL_NS set, the observer schedules periodic CatchUp polls.
    let obs_on = new_config(99, &members);
    assert_eq!(unsafe { qpx_config_set(obs_on, QPX_CONFIG_FOLLOW_INTERVAL_NS, 5_000_000) }, QPX_OK);
    let mut h_on = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(obs_on, 0, &mut h_on) }, QPX_OK);
    unsafe { qpx_config_free(obs_on) };
    pid = None;
    while unsafe { qpx_poll(h_on, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_PERSIST {
            pid = Some(act.id);
        }
    }
    assert_eq!(unsafe { qpx_persisted(h_on, 0, pid.unwrap()) }, QPX_OK);
    while unsafe { qpx_poll(h_on, &mut act) } == QPX_OK {}
    assert_eq!(unsafe { qpx_next_deadline(h_on, &mut dl) }, QPX_OK);
    assert_eq!(dl, 5_000_000);
    assert_eq!(unsafe { qpx_handle_timeout(h_on, dl) }, QPX_OK);
    let mut saw_send = false;
    while unsafe { qpx_poll(h_on, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_SEND {
            saw_send = true;
        }
    }
    assert!(saw_send, "follow_interval timeout must emit CatchUp send");
    unsafe { qpx_replica_free(h_on) };

    // QPX_CONFIG_PROBE_PEER_RTT accepts 0/1 and rejects 2.
    let cfg = new_config(0, &members);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_PLACEMENT, 1) }, QPX_OK);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_PROBE_PEER_RTT, 0) }, QPX_OK);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_PROBE_PEER_RTT, 2) }, QPX_ERR_INVALID_ARGUMENT);
    let mut h_probe = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, &mut h_probe) }, QPX_OK);
    unsafe { qpx_config_free(cfg) };
    assert_eq!(unsafe { qpx_is_member(h_probe, &mut is_mem) }, QPX_OK);
    assert!(is_mem, "member id=0 must report qpx_is_member == true");
    unsafe { qpx_replica_free(h_probe) };
}

#[test]
fn concurrent_calls_on_same_handle_either_succeed_or_return_concurrent_call() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct SharedHandle(*mut qpx_replica);
    // SAFETY: test exercises the handle's atomic busy guard across threads without freeing early.
    unsafe impl Send for SharedHandle {}
    // SAFETY: `qpx_replica` enforces mutual exclusion via `AtomicBool` in `with_inner`.
    unsafe impl Sync for SharedHandle {}

    let cfg = new_config(0, &[0]);
    let mut h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, &mut h) }, QPX_OK);
    unsafe { qpx_config_free(cfg) };
    let mut act = empty_action();
    while unsafe { qpx_poll(h, &mut act) } == QPX_OK {}

    let shared = Arc::new(SharedHandle(h));
    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();
    for _ in 0..2 {
        let s = Arc::clone(&shared);
        let st = Arc::clone(&stop);
        workers.push(std::thread::spawn(move || {
            let mut ci = 0u64;
            while !st.load(Ordering::Relaxed) {
                let rc = unsafe { qpx_commit_index(s.0, &mut ci) };
                assert!(rc == QPX_OK || rc == QPX_ERR_CONCURRENT_CALL, "unexpected rc={rc}");
            }
        }));
    }
    std::thread::sleep(std::time::Duration::from_millis(20));
    stop.store(true, Ordering::Relaxed);
    for w in workers {
        w.join().unwrap();
    }
    let s = unsafe { std::ffi::CStr::from_ptr(qpx_status_str(QPX_ERR_CONCURRENT_CALL)) };
    assert!(s.to_str().unwrap().contains("concurrent"), "{s:?}");
    unsafe { qpx_replica_free(h) };
}

#[test]
fn borrowed_action_record_pointers_stay_valid_across_repeated_calls_and_queries() {
    let cfg = new_config(0, &[0]);
    let mut h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, &mut h) }, QPX_OK);
    unsafe { qpx_config_free(cfg) };

    let mut act = empty_action();
    let mut startup_pid = None;
    while unsafe { qpx_poll(h, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_PERSIST {
            startup_pid = Some(act.id);
        }
    }
    assert_eq!(unsafe { qpx_persisted(h, 0, startup_pid.unwrap()) }, QPX_OK);
    while unsafe { qpx_poll(h, &mut act) } == QPX_OK {}

    // On a 1-node replica, proposing emits a Persist with >= 2 records (register + decision).
    let mut id = 0u64;
    assert_eq!(unsafe { qpx_propose(h, 1, b"borrowed-life".as_ptr(), 13, &mut id) }, QPX_OK);
    let mut saw_multi = false;
    while unsafe { qpx_poll(h, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_PERSIST && act.count >= 2 {
            saw_multi = true;
            // Collect ALL record slices before reading any of them.
            let mut slices = Vec::with_capacity(act.count);
            for k in 0..act.count {
                let (mut head, mut tail) =
                    (qpx_bytes { ptr: ptr::null(), len: 0 }, qpx_bytes { ptr: ptr::null(), len: 0 });
                assert_eq!(unsafe { qpx_action_record(h, k, &mut head, &mut tail) }, QPX_OK);
                slices.push((head, tail));
            }
            // Pure queries on the handle must not invalidate the borrowed pointers.
            let (mut ci, mut inc, mut is_mem, mut mval) = (0u64, 0u64, false, 0u64);
            assert_eq!(unsafe { qpx_commit_index(h, &mut ci) }, QPX_OK);
            assert_eq!(unsafe { qpx_incarnation(h, &mut inc) }, QPX_OK);
            assert_eq!(unsafe { qpx_is_member(h, &mut is_mem) }, QPX_OK);
            assert_eq!(unsafe { qpx_metric(h, QPX_METRIC_LIVE_REGISTERS, &mut mval) }, QPX_OK);
            assert!(is_mem);
            assert_eq!(inc, 1);

            for (head, tail) in slices {
                let mut total = 0usize;
                if head.len > 0 {
                    total += unsafe { std::slice::from_raw_parts(head.ptr, head.len) }.len();
                }
                if tail.len > 0 {
                    total += unsafe { std::slice::from_raw_parts(tail.ptr, tail.len) }.len();
                }
                assert!(total > 0);
            }
        }
    }
    assert!(saw_multi, "expected QPX_ACTION_PERSIST with count >= 2");
    unsafe { qpx_replica_free(h) };
}

#[test]
fn macro_option_and_metric_tables_match_header_and_abi() {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    let header_path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("include/quepaxa.h");
    let header = std::fs::read_to_string(&header_path).expect("read quepaxa.h");
    let mut header_cfg = BTreeMap::new();
    let mut header_metrics = BTreeMap::new();
    for line in header.lines() {
        let Some(rest) = line.strip_prefix("#define ") else { continue };
        let mut parts = rest.split_whitespace();
        let (Some(name), Some(val)) = (parts.next(), parts.next()) else { continue };
        if let Ok(n) = val.parse::<u32>() {
            if name.starts_with("QPX_CONFIG_") {
                header_cfg.insert(name.to_string(), n);
            } else if name.starts_with("QPX_METRIC_") {
                header_metrics.insert(name.to_string(), n);
            }
        }
    }

    assert_eq!(header_cfg.len(), QPX_CONFIG_OPTION_IDS.len());
    assert_eq!(header_metrics.len(), QPX_METRIC_IDS.len());
    for &id in QPX_CONFIG_OPTION_IDS {
        assert!(header_cfg.values().any(|&v| v == id), "config id {id} missing from header");
    }
    for &id in QPX_METRIC_IDS {
        assert!(header_metrics.values().any(|&v| v == id), "metric id {id} missing from header");
    }

    let cfg = new_config(0, &[0]);
    for &opt in QPX_CONFIG_OPTION_IDS {
        assert_eq!(unsafe { qpx_config_set(cfg, opt, 1) }, QPX_OK, "option {opt}");
    }
    unsafe { qpx_config_free(cfg) };

    let valid_cfg = new_config(0, &[0]);
    let mut h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(valid_cfg, 0, &mut h) }, QPX_OK);
    unsafe { qpx_config_free(valid_cfg) };
    let mut val = 0u64;
    for &m in QPX_METRIC_IDS {
        assert_eq!(unsafe { qpx_metric(h, m, &mut val) }, QPX_OK, "metric {m}");
    }
    unsafe { qpx_replica_free(h) };
}

#[test]
fn fence_can_install_snapshot_and_max_outstanding_bytes_work_over_abi() {
    // QPX_CONFIG_MAX_OUTSTANDING_BYTES rejects < max_batch_bytes and enforces backpressure.
    let bad_cfg = new_config(0, &[0]);
    assert_eq!(unsafe { qpx_config_set(bad_cfg, QPX_CONFIG_MAX_OUTSTANDING_BYTES, 64) }, QPX_OK);
    let mut bad_h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(bad_cfg, 0, &mut bad_h) }, QPX_ERR_INVALID_CONFIG);
    assert!(bad_h.is_null());
    unsafe { qpx_config_free(bad_cfg) };

    let members = [0u32, 1, 2];
    let cfg0 = new_config(0, &members);
    assert_eq!(unsafe { qpx_config_set(cfg0, QPX_CONFIG_MAX_BATCH_BYTES, 128) }, QPX_OK);
    assert_eq!(unsafe { qpx_config_set(cfg0, QPX_CONFIG_MAX_OUTSTANDING_BYTES, 128) }, QPX_OK);
    let mut h0 = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(cfg0, 0, &mut h0) }, QPX_OK);
    unsafe { qpx_config_free(cfg0) };

    // Drain startup persist on h0, then verify max_outstanding_bytes backpressure.
    let mut act = empty_action();
    let mut pid = None;
    while unsafe { qpx_poll(h0, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_PERSIST {
            pid = Some(act.id);
        }
    }
    assert_eq!(unsafe { qpx_persisted(h0, 0, pid.unwrap()) }, QPX_OK);
    while unsafe { qpx_poll(h0, &mut act) } == QPX_OK {}

    let mut id1 = 0u64;
    let payload = [0xABu8; 80];
    assert_eq!(unsafe { qpx_propose(h0, 0, payload.as_ptr(), payload.len(), &mut id1) }, QPX_OK);
    while unsafe { qpx_poll(h0, &mut act) } == QPX_OK {}
    assert_eq!(
        unsafe { qpx_propose(h0, 0, payload.as_ptr(), payload.len(), &mut id1) },
        QPX_ERR_BUSY,
        "second 80B proposal exceeds max_outstanding_bytes=128"
    );

    // qpx_fence drops pending proposals and transitions replica to fenced.
    assert_eq!(unsafe { qpx_fence(h0) }, QPX_OK);
    let mut saw_dropped = false;
    while unsafe { qpx_poll(h0, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_DROPPED && act.id == id1 && act.flags == QPX_DROP_FENCED {
            saw_dropped = true;
        }
    }
    assert!(saw_dropped, "qpx_fence must emit QPX_ACTION_DROPPED with QPX_DROP_FENCED");
    assert_eq!(unsafe { qpx_propose(h0, 0, b"after".as_ptr(), 5, &mut id1) }, QPX_ERR_FENCED);
    while unsafe { qpx_poll(h0, &mut act) } == QPX_OK {}
    // Second qpx_fence is idempotent.
    assert_eq!(unsafe { qpx_fence(h0) }, QPX_OK);

    // qpx_can_install_snapshot checks validity without requiring drain and rejects fenced handles.
    let mut can = false;
    assert_eq!(unsafe { qpx_can_install_snapshot(h0, 0, ptr::null(), 0, &mut can) }, QPX_ERR_FENCED);
    assert_eq!(
        unsafe { qpx_can_install_snapshot(h0, 0, ptr::null(), 0, ptr::null_mut()) },
        QPX_ERR_INVALID_ARGUMENT
    );
    unsafe { qpx_replica_free(h0) };

    // Build a committed snapshot on a 1-node replica and check qpx_can_install_snapshot on a fresh one.
    let c_src = new_config(0, &[0]);
    let mut h_src = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(c_src, 0, &mut h_src) }, QPX_OK);
    unsafe { qpx_config_free(c_src) };
    let mut drain_one = |h: *mut qpx_replica| loop {
        let mut p = None;
        while unsafe { qpx_poll(h, &mut act) } == QPX_OK {
            if act.kind == QPX_ACTION_PERSIST {
                p = Some(act.id);
            }
        }
        let Some(pid) = p else { break };
        assert_eq!(unsafe { qpx_persisted(h, 0, pid) }, QPX_OK);
    };
    drain_one(h_src);
    assert_eq!(unsafe { qpx_propose(h_src, 0, b"snap".as_ptr(), 4, &mut id1) }, QPX_OK);
    drain_one(h_src);
    let mut cs_len = 0usize;
    assert_eq!(unsafe { qpx_core_state(h_src, ptr::null_mut(), 0, &mut cs_len) }, QPX_BUFFER_TOO_SMALL);
    let mut cs = vec![0u8; cs_len];
    assert_eq!(unsafe { qpx_core_state(h_src, cs.as_mut_ptr(), cs.len(), &mut cs_len) }, QPX_OK);
    unsafe { qpx_replica_free(h_src) };

    let c_dst = new_config(0, &[0]);
    let mut h_dst = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(c_dst, 0, &mut h_dst) }, QPX_OK);
    unsafe { qpx_config_free(c_dst) };
    // Works even while startup persist is undrained.
    assert_eq!(unsafe { qpx_can_install_snapshot(h_dst, 0, cs.as_ptr(), cs.len(), &mut can) }, QPX_OK);
    assert!(can);
    assert_eq!(
        unsafe { qpx_can_install_snapshot(h_dst, 1, cs.as_ptr(), cs.len(), &mut can) },
        QPX_ERR_INVALID_CORE_STATE
    );
    assert_eq!(
        unsafe { qpx_can_install_snapshot(h_dst, 0, b"bad".as_ptr(), 3, &mut can) },
        QPX_ERR_INVALID_CORE_STATE
    );
    drain_one(h_dst);
    assert_eq!(unsafe { qpx_install_snapshot(h_dst, 0, 0, cs.as_ptr(), cs.len()) }, QPX_OK);
    drain_one(h_dst);
    assert_eq!(unsafe { qpx_can_install_snapshot(h_dst, 0, cs.as_ptr(), cs.len(), &mut can) }, QPX_OK);
    assert!(!can);
    unsafe { qpx_replica_free(h_dst) };
}
