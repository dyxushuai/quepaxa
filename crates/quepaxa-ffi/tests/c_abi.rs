//! Exercises the C ABI from Rust (also run under Miri to catch undefined behaviour).
#![expect(
    clippy::undocumented_unsafe_blocks,
    reason = "integration test exercises the raw C ABI directly across valid and invalid arguments"
)]

use std::ptr;

use quepaxa_ffi::*;

const N: usize = 3;

/// A configuration for replica `id` of `members`; free it with `qpx_config_free`.
fn config(id: u32, members: &[u32]) -> *mut qpx_config {
    let mut cfg = ptr::null_mut();
    let seed = [id as u8 + 1; 32];
    let rc = unsafe {
        qpx_config_new(
            b"rust-c-abi-tests".as_ptr(),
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

/// `qpx_replica_bootstrap` / `qpx_replica_new` from `cfg` and `records`, then frees `cfg`.
fn replica_from(cfg: *mut qpx_config, records: &[qpx_bytes]) -> (i32, *mut qpx_replica) {
    let mut h = ptr::null_mut();
    let rc = if records.is_empty() {
        unsafe { qpx_replica_bootstrap(cfg, 0, &mut h) }
    } else {
        unsafe { qpx_replica_new(cfg, records.as_ptr(), records.len(), 0, &mut h) }
    };
    unsafe { qpx_config_free(cfg) };
    (rc, h)
}

unsafe fn new_replica(i: u32, members: &[u32; N]) -> *mut qpx_replica {
    let (rc, h) = replica_from(config(i, members), &[]);
    assert_eq!(rc, QPX_OK);
    h
}

fn empty_bytes() -> qpx_bytes {
    qpx_bytes { ptr: ptr::null(), len: 0 }
}

fn empty_action() -> qpx_action {
    qpx_action {
        kind: 0,
        flags: 0,
        id: 0,
        slot: 0,
        peer: 0,
        head: empty_bytes(),
        tail: empty_bytes(),
        count: 0,
        then_count: 0,
    }
}

fn copy(b: qpx_bytes) -> Vec<u8> {
    if b.len == 0 {
        return Vec::new();
    }
    // SAFETY: the library returned a valid borrowed range, used before the next call.
    unsafe { std::slice::from_raw_parts(b.ptr, b.len) }.to_vec()
}

fn copy_frame(head: qpx_bytes, tail: qpx_bytes) -> Vec<u8> {
    let mut out = Vec::with_capacity(head.len + tail.len);
    out.extend_from_slice(&copy(head));
    out.extend_from_slice(&copy(tail));
    out
}

/// Executes every action of replica `i`, collecting committed payloads into `out`.
unsafe fn drain(r: &[*mut qpx_replica], i: usize, net: &mut Vec<(u32, Vec<u8>)>, out: &mut Vec<Vec<u8>>) {
    let mut last_persist = None;
    loop {
        let mut a = empty_action();
        let rc = unsafe { qpx_poll(r[i], &mut a) };
        if rc == QPX_EMPTY {
            break;
        }
        assert_eq!(rc, QPX_OK);
        match a.kind {
            QPX_ACTION_SEND => net.push((a.peer, copy_frame(a.head, a.tail))),
            QPX_ACTION_PERSIST => {
                for k in 0..a.count {
                    let (mut head, mut tail) = (empty_bytes(), empty_bytes());
                    assert_eq!(unsafe { qpx_action_record(r[i], k, &mut head, &mut tail) }, QPX_OK);
                    assert!(head.len + tail.len > 0);
                }
                for k in 0..a.then_count {
                    let (mut to, mut head, mut tail) = (0, empty_bytes(), empty_bytes());
                    assert_eq!(unsafe { qpx_action_then(r[i], k, &mut to, &mut head, &mut tail) }, QPX_OK);
                    net.push((to, copy_frame(head, tail)));
                }
                last_persist = Some(a.id);
            }
            QPX_ACTION_COMMIT => {
                for k in 0..a.count {
                    let mut e = qpx_entry { origin: 0, incarnation: 0, id: 0, payload: empty_bytes() };
                    assert_eq!(unsafe { qpx_action_entry(r[i], k, &mut e) }, QPX_OK);
                    out.push(copy(e.payload));
                }
            }
            QPX_ACTION_RECONFIGURED => {
                let mut members = Vec::new();
                for k in 0..a.count {
                    let mut m = 0;
                    assert_eq!(unsafe { qpx_action_member(r[i], k, &mut m) }, QPX_OK);
                    members.push(m);
                }
                let mut m = 0;
                assert_eq!(unsafe { qpx_action_member(r[i], a.count, &mut m) }, QPX_ERR_INVALID_ARGUMENT);
                out.push(format!("epoch {} from {} {members:?}", a.id, a.slot).into_bytes());
            }
            QPX_ACTION_RETIRED => out.push(format!("retired {}", a.id).into_bytes()),
            QPX_ACTION_DROPPED => out.push(format!("dropped {} reason {}", a.id, a.flags).into_bytes()),
            _ => {}
        }
    }
    if let Some(id) = last_persist {
        assert_eq!(unsafe { qpx_persisted(r[i], 0, id) }, QPX_OK);
        unsafe { drain(r, i, net, out) };
    }
}

#[test]
fn three_replicas_commit_through_the_c_abi() {
    let members = [0, 1, 2];
    let r: Vec<_> = (0..N as u32).map(|i| unsafe { new_replica(i, &members) }).collect();
    let mut net = Vec::new();
    let mut commits = vec![Vec::new(); N];
    for (i, c) in commits.iter_mut().enumerate() {
        unsafe { drain(&r, i, &mut net, c) };
    }
    let mut id = 0;
    assert_eq!(unsafe { qpx_propose(r[2], 0, b"hi".as_ptr(), 2, &mut id) }, QPX_OK);
    unsafe { drain(&r, 2, &mut net, &mut commits[2]) };
    while !net.is_empty() {
        let (to, m) = net.remove(0);
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, m.as_ptr(), m.len()) }, QPX_OK);
        unsafe { drain(&r, to as usize, &mut net, &mut commits[to as usize]) };
    }
    for (i, c) in commits.iter().enumerate() {
        assert_eq!(c, &vec![b"hi".to_vec()], "replica {i}");
        let mut ci = 0;
        assert_eq!(unsafe { qpx_commit_index(r[i], &mut ci) }, QPX_OK);
        assert_eq!(ci, 1);
    }
    for h in r {
        unsafe { qpx_replica_free(h) };
    }
}

#[test]
fn read_ids_survive_the_c_abi_without_colliding_with_writes() {
    let (rc, h) = replica_from(config(0, &[0]), &[]);
    assert_eq!(rc, QPX_OK);
    let (mut net, mut commits) = (Vec::new(), Vec::new());
    unsafe { drain(&[h], 0, &mut net, &mut commits) };
    let mut write = 0;
    assert_eq!(unsafe { qpx_propose(h, 0, b"x".as_ptr(), 1, &mut write) }, QPX_OK);
    unsafe { drain(&[h], 0, &mut net, &mut commits) };
    let mut read = 0;
    assert_eq!(unsafe { qpx_read_barrier(h, 0, &mut read) }, QPX_OK);
    assert!(read > i64::MAX as u64, "read ids must preserve their high bit");
    assert_ne!(read, write);
    let mut action = empty_action();
    assert_eq!(unsafe { qpx_poll(h, &mut action) }, QPX_OK);
    assert_eq!((action.kind, action.id), (QPX_ACTION_READ_READY, read));
    assert_eq!(unsafe { qpx_poll(h, &mut action) }, QPX_EMPTY);
    let mut next_write = 0;
    assert_eq!(unsafe { qpx_propose(h, 0, b"y".as_ptr(), 1, &mut next_write) }, QPX_OK);
    assert_eq!(next_write, write + 1, "reads leave the write sequence contiguous");
    unsafe { drain(&[h], 0, &mut net, &mut commits) };
    unsafe { qpx_replica_free(h) };
}

#[test]
fn contract_violations_are_reported_not_undefined() {
    let members = [0, 1, 2];
    let h = unsafe { new_replica(0, &members) };
    let mut id = 0;
    // The incarnation persist is still undrained.
    assert_eq!(unsafe { qpx_propose(h, 0, ptr::null(), 0, &mut id) }, QPX_ERR_NOT_DRAINED);
    let mut a = empty_action();
    // Taking the last action is not enough: the poll must report QPX_EMPTY.
    assert_eq!(unsafe { qpx_poll(h, &mut a) }, QPX_OK);
    assert_eq!(unsafe { qpx_propose(h, 0, ptr::null(), 0, &mut id) }, QPX_ERR_NOT_DRAINED);
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {}
    assert_eq!(unsafe { qpx_propose(h, 0, ptr::null(), 5, &mut id) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_propose(h, 0, ptr::null(), 0, ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_poll(ptr::null_mut(), &mut a) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_persisted(h, 0, 99) }, QPX_ERR_UNKNOWN_PERSIST_ID);
    let (mut head, mut tail) = (empty_bytes(), empty_bytes());
    assert_eq!(unsafe { qpx_action_record(h, 0, &mut head, &mut tail) }, QPX_ERR_INVALID_ARGUMENT);
    let mut len = 0;
    assert_eq!(unsafe { qpx_core_state(h, ptr::null_mut(), 0, &mut len) }, QPX_BUFFER_TOO_SMALL);
    let mut buf = vec![0u8; len];
    assert_eq!(unsafe { qpx_core_state(h, buf.as_mut_ptr(), buf.len(), &mut len) }, QPX_OK);
    assert_eq!(unsafe { qpx_compact(h, 0, 0, buf.as_ptr(), buf.len()) }, QPX_ERR_INVALID_CORE_STATE);
    unsafe { qpx_replica_free(h) };
    unsafe { qpx_replica_free(ptr::null_mut()) };
}

#[test]
fn bad_config_and_corrupt_records_are_rejected() {
    assert_eq!(replica_from(config(0, &[]), &[]).0, QPX_ERR_INVALID_CONFIG);
    let junk = qpx_bytes { ptr: b"junk".as_ptr(), len: 4 };
    let (rc, h) = replica_from(config(0, &[0]), &[junk]);
    assert_eq!(rc, QPX_ERR_CORRUPT_RECORD);
    assert!(h.is_null());
    let mut h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_new(ptr::null(), ptr::null(), 0, 0, &mut h) }, QPX_ERR_INVALID_ARGUMENT);
    let mut cfg = ptr::null_mut();
    let seed = [0u8; 32];
    let rc = unsafe { qpx_config_new(ptr::null(), 0, ptr::null(), 0, seed.as_ptr(), &mut cfg) };
    assert_eq!(rc, QPX_ERR_INVALID_ARGUMENT, "a cluster id is required");
    unsafe { qpx_config_free(ptr::null_mut()) };
}

#[test]
fn status_strings_are_static_and_nul_terminated() {
    for rc in [QPX_OK, QPX_ERR_PANIC, QPX_ERR_POISONED, 12345] {
        let s = unsafe { std::ffi::CStr::from_ptr(qpx_status_str(rc)) };
        assert!(!s.to_bytes().is_empty());
    }
    assert_eq!(qpx_abi_version(), (QPX_ABI_VERSION_MAJOR << 16) | QPX_ABI_VERSION_MINOR);
}

fn last_error() -> String {
    let mut len = 0;
    assert_eq!(unsafe { qpx_last_error(ptr::null_mut(), 0, &mut len) }, QPX_BUFFER_TOO_SMALL);
    let mut buf = vec![0u8; len];
    assert_eq!(unsafe { qpx_last_error(buf.as_mut_ptr().cast(), len, &mut len) }, QPX_OK);
    std::ffi::CStr::from_bytes_with_nul(&buf).unwrap().to_string_lossy().into_owned()
}

#[test]
fn last_error_explains_an_invalid_config() {
    assert_eq!(replica_from(config(0, &[0, 0]), &[]).0, QPX_ERR_INVALID_CONFIG);
    assert!(last_error().contains("members must be unique"), "{}", last_error());
    // A later failure in argument checking replaces the old description.
    assert_eq!(unsafe { qpx_poll(ptr::null_mut(), ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(last_error().contains("invalid argument"), "{}", last_error());
}

#[test]
fn options_are_set_one_by_one_and_checked() {
    let cfg = config(0, &[0]);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_HEDGE_MAX_NS, 7_000_000) }, QPX_OK);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_MAX_IN_FLIGHT_SLOTS, 16) }, QPX_OK);
    // Too large for the option, or an option this library does not know: refused, named.
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_MAX_BATCH_BYTES, 1 << 32) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(last_error().contains("out of range"), "{}", last_error());
    assert_eq!(unsafe { qpx_config_set(cfg, 999, 1) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(last_error().contains("unknown config option 999"), "{}", last_error());
    assert_eq!(
        unsafe { qpx_config_set(ptr::null_mut(), QPX_CONFIG_HEDGE_MIN_NS, 1) },
        QPX_ERR_INVALID_ARGUMENT
    );
    // Consistency is checked when the replica is created.
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_MAX_IN_FLIGHT_SLOTS, 1000) }, QPX_OK);
    assert_eq!(replica_from(cfg, &[]).0, QPX_ERR_INVALID_CONFIG);
}

#[test]
fn options_take_effect_and_a_rejected_value_changes_nothing() {
    let cfg = config(0, &[0]);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_MAX_OUTSTANDING_PROPOSALS, 1) }, QPX_OK);
    let rejected =
        unsafe { qpx_config_set(cfg, QPX_CONFIG_MAX_OUTSTANDING_PROPOSALS, u64::from(u32::MAX) + 1) };
    assert_eq!(rejected, QPX_ERR_INVALID_ARGUMENT);
    let (rc, h) = replica_from(cfg, &[]);
    assert_eq!(rc, QPX_OK);
    let mut a = empty_action();
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {}
    let mut id = 0;
    assert_eq!(unsafe { qpx_propose(h, 0, b"x".as_ptr(), 1, &mut id) }, QPX_OK);
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {}
    assert_eq!(unsafe { qpx_propose(h, 0, b"y".as_ptr(), 1, &mut id) }, QPX_ERR_BUSY, "still at most one");
    unsafe { qpx_replica_free(h) };
    // The largest u32 is in range for every u32 option; every option is known.
    let cfg = config(0, &[0]);
    for option in [
        QPX_CONFIG_MAX_BATCH_BYTES,
        QPX_CONFIG_MAX_MESSAGE_BYTES,
        QPX_CONFIG_MAX_IN_FLIGHT_SLOTS,
        QPX_CONFIG_MAX_OUTSTANDING_PROPOSALS,
        QPX_CONFIG_RETRANSMIT_INTERVAL_NS,
        QPX_CONFIG_HEDGE_MIN_NS,
        QPX_CONFIG_HEDGE_MAX_NS,
        QPX_CONFIG_PLACEMENT_SUSTAIN_NS,
        QPX_CONFIG_PLACEMENT_HOLD_NS,
        QPX_CONFIG_INLINE_BATCH_BYTES,
        QPX_CONFIG_CONTENT_CACHE_BYTES,
        QPX_CONFIG_MAX_OUTSTANDING_BYTES,
    ] {
        assert_eq!(unsafe { qpx_config_set(cfg, option, u64::from(u32::MAX)) }, QPX_OK, "option {option}");
    }
    // A switch takes 0 or 1 only.
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_PLACEMENT, 1) }, QPX_OK);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_PLACEMENT, 2) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_TUNE_IN_FLIGHT_SLOTS, 1) }, QPX_OK);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_TUNE_IN_FLIGHT_SLOTS, 2) }, QPX_ERR_INVALID_ARGUMENT);
    unsafe { qpx_config_free(cfg) };
}

#[test]
fn a_replica_keeps_its_own_copy_of_the_config() {
    let members = [0u32, 1, 2];
    let cfg = config(0, &members);
    let mut h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, &mut h) }, QPX_OK);
    unsafe { qpx_config_free(cfg) };
    let mut a = empty_action();
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {}
    let mut id = 0;
    assert_eq!(unsafe { qpx_propose(h, 0, b"x".as_ptr(), 1, &mut id) }, QPX_OK);
    unsafe { qpx_replica_free(h) };
}

#[test]
fn metrics_are_readable_over_the_abi() {
    let members = [0, 1, 2];
    let h = unsafe { new_replica(0, &members) };
    let garbage = b"not a message";
    let mut a = empty_action();
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {}
    assert_eq!(unsafe { qpx_handle_message(h, 0, garbage.as_ptr(), garbage.len()) }, QPX_OK);
    let mut v = 0;
    assert_eq!(unsafe { qpx_metric(h, QPX_METRIC_MESSAGES_REJECTED, &mut v) }, QPX_OK);
    assert_eq!(v, 1);
    assert_eq!(unsafe { qpx_metric(h, QPX_METRIC_LIVE_REGISTERS, &mut v) }, QPX_OK);
    for metric in 1..=QPX_METRIC_FORWARD_RESENT_BYTES {
        assert_eq!(unsafe { qpx_metric(h, metric, &mut v) }, QPX_OK, "metric {metric}");
    }
    // Replica 0 leads the configured members (epoch 0).
    for (metric, want) in [
        (QPX_METRIC_EPOCH, 0),
        (QPX_METRIC_LEADER_POSITION, 0),
        (QPX_METRIC_PLACEMENT_MOVES, 0),
        (QPX_METRIC_IN_FLIGHT_SLOTS, 8),
        (QPX_METRIC_PIPELINE_ADJUSTMENTS, 0),
        (QPX_METRIC_HEDGES_AT_BOUND, 0),
        (QPX_METRIC_FORWARD_RESENDS, 0),
        (QPX_METRIC_FORWARD_RESENT_BYTES, 0),
    ] {
        assert_eq!(unsafe { qpx_metric(h, metric, &mut v) }, QPX_OK);
        assert_eq!(v, want, "metric {metric}");
    }
    assert_eq!(
        unsafe { qpx_metric(h, QPX_METRIC_LIVE_REGISTERS, ptr::null_mut()) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert_eq!(unsafe { qpx_metric(h, 0, &mut v) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(last_error().contains("unknown metric 0"), "{}", last_error());
    unsafe { qpx_replica_free(h) };
}

#[test]
fn leader_order_is_a_permutation_of_the_members() {
    let members = [0u32, 1, 2];
    let with_order = |order: &[u32]| {
        let cfg = config(0, &members);
        assert_eq!(unsafe { qpx_config_set_leader_order(cfg, order.as_ptr(), order.len()) }, QPX_OK);
        let (rc, h) = replica_from(cfg, &[]);
        unsafe { qpx_replica_free(h) };
        rc
    };
    assert_eq!(with_order(&[2, 0, 1]), QPX_OK);
    assert_eq!(with_order(&[]), QPX_OK, "none: by id");
    assert_eq!(with_order(&[2, 2, 1]), QPX_ERR_INVALID_CONFIG);
    let cfg = config(0, &members);
    assert_eq!(unsafe { qpx_config_set_leader_order(cfg, ptr::null(), 3) }, QPX_ERR_INVALID_ARGUMENT);
    unsafe { qpx_config_free(cfg) };
}

#[test]
fn membership_changes_through_the_c_abi() {
    let members = [0, 1, 2];
    let r: Vec<_> = (0..N as u32).map(|i| unsafe { new_replica(i, &members) }).collect();
    let mut net = Vec::new();
    let mut seen = vec![Vec::new(); N];
    let run = |net: &mut Vec<(u32, Vec<u8>)>, seen: &mut Vec<Vec<Vec<u8>>>| {
        while !net.is_empty() {
            let (to, m) = net.remove(0);
            assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, m.as_ptr(), m.len()) }, QPX_OK);
            unsafe { drain(&r, to as usize, net, &mut seen[to as usize]) };
        }
    };
    for (i, c) in seen.iter_mut().enumerate() {
        unsafe { drain(&r, i, &mut net, c) };
    }
    // Replica 2 leaves; replica 1 becomes the preferred leader.
    let (next, order) = ([0u32, 1], [1u32, 0]);
    let mut id = 0;
    let rc = unsafe { qpx_propose_reconfiguration(r[0], 0, next.as_ptr(), 2, order.as_ptr(), 2, &mut id) };
    assert_eq!(rc, QPX_OK);
    unsafe { drain(&r, 0, &mut net, &mut seen[0]) };
    let again = unsafe { qpx_propose_reconfiguration(r[0], 0, members.as_ptr(), 3, ptr::null(), 0, &mut id) };
    assert_eq!(again, QPX_ERR_RECONFIGURATION_PENDING);
    let bad = unsafe { qpx_propose_reconfiguration(r[0], 0, ptr::null(), 3, ptr::null(), 0, &mut id) };
    assert_eq!(bad, QPX_ERR_INVALID_ARGUMENT);
    run(&mut net, &mut seen);
    for k in 0..70u32 {
        let p = k.to_le_bytes();
        assert_eq!(unsafe { qpx_propose(r[1], 0, p.as_ptr(), p.len(), &mut id) }, QPX_OK);
        unsafe { drain(&r, 1, &mut net, &mut seen[1]) };
        run(&mut net, &mut seen);
    }
    for (i, s) in seen.iter().enumerate() {
        let changes: Vec<String> = s
            .iter()
            .filter(|e| e.starts_with(b"epoch"))
            .map(|e| String::from_utf8_lossy(e).into_owned())
            .collect();
        assert_eq!(changes, ["epoch 1 from 64 [1, 0]"], "replica {i}");
    }
    // The removed replica learns on its timer that the new members have the old slots.
    for (i, s) in seen.iter_mut().enumerate() {
        assert_eq!(unsafe { qpx_handle_timeout(r[i], 1_000_000_000) }, QPX_OK);
        unsafe { drain(&r, i, &mut net, s) };
    }
    run(&mut net, &mut seen);
    for (i, s) in seen.iter().enumerate() {
        let retired = s.iter().filter(|e| e.starts_with(b"retired")).count();
        assert_eq!((i, retired), (i, usize::from(i == 2)));
    }
    assert!(seen[2].iter().any(|e| e == b"retired 1"));
    for h in r {
        unsafe { qpx_replica_free(h) };
    }
}

#[test]
fn the_same_members_with_a_new_order_move_the_leader() {
    let members = [0u32, 1, 2];
    let r: Vec<_> = (0..N as u32).map(|i| unsafe { new_replica(i, &members) }).collect();
    let mut net = Vec::new();
    let mut seen = vec![Vec::new(); N];
    let run = |net: &mut Vec<(u32, Vec<u8>)>, seen: &mut Vec<Vec<Vec<u8>>>| {
        while !net.is_empty() {
            let (to, m) = net.remove(0);
            assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, m.as_ptr(), m.len()) }, QPX_OK);
            unsafe { drain(&r, to as usize, net, &mut seen[to as usize]) };
        }
    };
    for (i, c) in seen.iter_mut().enumerate() {
        unsafe { drain(&r, i, &mut net, c) };
    }
    let (order, mut id) = ([2u32, 0, 1], 0);
    let rc = unsafe { qpx_propose_reconfiguration(r[0], 0, members.as_ptr(), 3, order.as_ptr(), 3, &mut id) };
    assert_eq!(rc, QPX_OK);
    unsafe { drain(&r, 0, &mut net, &mut seen[0]) };
    run(&mut net, &mut seen);
    for k in 0..70u32 {
        let p = k.to_le_bytes();
        assert_eq!(unsafe { qpx_propose(r[1], 0, p.as_ptr(), p.len(), &mut id) }, QPX_OK);
        unsafe { drain(&r, 1, &mut net, &mut seen[1]) };
        run(&mut net, &mut seen);
    }
    for (i, s) in seen.iter().enumerate() {
        let changes: Vec<String> = s
            .iter()
            .filter(|e| e.starts_with(b"epoch"))
            .map(|e| String::from_utf8_lossy(e).into_owned())
            .collect();
        assert_eq!(changes, ["epoch 1 from 64 [2, 0, 1]"], "replica {i}");
    }
    for h in r {
        unsafe { qpx_replica_free(h) };
    }
}

#[test]
fn a_change_overtaken_by_another_is_dropped_as_superseded() {
    let members = [0, 1, 2];
    let r: Vec<_> = (0..N as u32).map(|i| unsafe { new_replica(i, &members) }).collect();
    let mut net = Vec::new();
    let mut seen = vec![Vec::new(); N];
    for (i, c) in seen.iter_mut().enumerate() {
        unsafe { drain(&r, i, &mut net, c) };
    }
    // Both changes are computed from the starting order; whichever is decided first wins.
    let (mut first, mut second) = (0, 0);
    let order = [1u32, 0, 2];
    let rc =
        unsafe { qpx_propose_reconfiguration(r[0], 0, members.as_ptr(), 3, order.as_ptr(), 3, &mut first) };
    assert_eq!(rc, QPX_OK);
    let order = [2u32, 0, 1];
    let rc =
        unsafe { qpx_propose_reconfiguration(r[1], 0, members.as_ptr(), 3, order.as_ptr(), 3, &mut second) };
    assert_eq!(rc, QPX_OK);
    for (i, c) in seen.iter_mut().enumerate() {
        unsafe { drain(&r, i, &mut net, c) };
    }
    while !net.is_empty() {
        let (to, m) = net.remove(0);
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, m.as_ptr(), m.len()) }, QPX_OK);
        unsafe { drain(&r, to as usize, &mut net, &mut seen[to as usize]) };
    }
    let dropped: Vec<_> = seen
        .iter()
        .flatten()
        .filter(|e| e.starts_with(b"dropped"))
        .map(|e| String::from_utf8_lossy(e).into_owned())
        .collect();
    assert_eq!(dropped.len(), 1, "{dropped:?}");
    let losing = if seen[0].iter().any(|e| e.starts_with(b"dropped")) { first } else { second };
    assert_eq!(dropped[0], format!("dropped {losing} reason {QPX_DROP_SUPERSEDED}"));
    for h in r {
        unsafe { qpx_replica_free(h) };
    }
}

/// A handle moved to another thread; the contract allows it while calls do not overlap.
struct Moved(*mut qpx_replica);

// SAFETY: each `Moved` is used by one thread at a time.
unsafe impl Send for Moved {}

/// Proposes each payload on a single-member replica and returns what it committed.
unsafe fn commit_alone(h: *mut qpx_replica, payloads: &[&[u8]]) -> Vec<Vec<u8>> {
    let (mut net, mut commits) = (Vec::new(), Vec::new());
    unsafe { drain(&[h], 0, &mut net, &mut commits) };
    for p in payloads {
        let mut id = 0;
        assert_eq!(unsafe { qpx_propose(h, 0, p.as_ptr(), p.len(), &mut id) }, QPX_OK);
        unsafe { drain(&[h], 0, &mut net, &mut commits) };
    }
    assert!(net.is_empty());
    commits
}

#[test]
fn a_handle_moves_to_another_thread() {
    let (rc, h) = replica_from(config(0, &[0]), &[]);
    assert_eq!(rc, QPX_OK);
    let h = Moved(h);
    let committed = std::thread::spawn(move || {
        let h = h;
        let committed = unsafe { commit_alone(h.0, &[b"moved"]) };
        let mut ci = 0;
        assert_eq!(unsafe { qpx_commit_index(h.0, &mut ci) }, QPX_OK);
        unsafe { qpx_replica_free(h.0) };
        (committed, ci)
    })
    .join()
    .unwrap();
    assert_eq!(committed, (vec![b"moved".to_vec()], 1));
}

#[test]
fn handles_on_different_threads_do_not_interfere() {
    let run = |payloads: &'static [&'static [u8]]| {
        let (rc, h) = replica_from(config(0, &[0]), &[]);
        assert_eq!(rc, QPX_OK);
        let h = Moved(h);
        std::thread::spawn(move || {
            let h = h;
            let committed = unsafe { commit_alone(h.0, payloads) };
            let mut decided = 0;
            assert_eq!(unsafe { qpx_metric(h.0, QPX_METRIC_SLOTS_DECIDED, &mut decided) }, QPX_OK);
            unsafe { qpx_replica_free(h.0) };
            (committed, decided)
        })
    };
    let a = run(&[b"a1", b"a2"]);
    let b = run(&[b"b1", b"b2", b"b3"]);
    let (a, b) = (a.join().unwrap(), b.join().unwrap());
    assert_eq!(a, (vec![b"a1".to_vec(), b"a2".to_vec()], 2));
    assert_eq!(b, (vec![b"b1".to_vec(), b"b2".to_vec(), b"b3".to_vec()], 3));
}

#[test]
fn last_error_is_per_thread() {
    let failed = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        s.spawn(|| {
            assert_eq!(unsafe { qpx_poll(ptr::null_mut(), ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
            failed.wait();
            assert!(last_error().contains("invalid argument"), "{}", last_error());
        });
        s.spawn(|| {
            failed.wait();
            assert_eq!(last_error(), "", "another thread's failure leaked into this one");
        });
    });
}

#[test]
fn misaligned_pointers_and_overflowing_lengths_are_rejected_without_ub() {
    let mut backing = [0u64; 4];
    let unaligned_u8 = (backing.as_mut_ptr() as *mut u8).wrapping_add(1);
    let unaligned_u32 = unaligned_u8.cast::<u32>();
    let unaligned_u64 = unaligned_u8.cast::<u64>();
    let unaligned_usize = unaligned_u8.cast::<usize>();
    let unaligned_cfg = unaligned_u8.cast::<qpx_config>();
    let unaligned_cfg_out = unaligned_u8.cast::<*mut qpx_config>();
    let unaligned_rep = unaligned_u8.cast::<qpx_replica>();
    let unaligned_rep_out = unaligned_u8.cast::<*mut qpx_replica>();
    let unaligned_records = unaligned_u8.cast::<qpx_bytes>();
    let unaligned_action = unaligned_u8.cast::<qpx_action>();

    let cluster = *b"audit-cluster-01";
    let seed = [7u8; 32];
    let mut cfg = ptr::null_mut();
    assert_eq!(
        unsafe { qpx_config_new(cluster.as_ptr(), 0, unaligned_u32, 1, seed.as_ptr(), &mut cfg) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert_eq!(
        unsafe { qpx_config_new(cluster.as_ptr(), 0, ptr::null(), 0, seed.as_ptr(), unaligned_cfg_out) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert_eq!(
        unsafe { qpx_config_new(cluster.as_ptr(), 0, [0u32].as_ptr(), usize::MAX, seed.as_ptr(), &mut cfg) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert_eq!(unsafe { qpx_config_set(unaligned_cfg, QPX_CONFIG_PLACEMENT, 1) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(
        unsafe { qpx_config_set_leader_order(unaligned_cfg, ptr::null(), 0) },
        QPX_ERR_INVALID_ARGUMENT
    );

    let cfg = config(0, &[0]);
    assert_eq!(unsafe { qpx_config_set_leader_order(cfg, unaligned_u32, 1) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(
        unsafe { qpx_config_set_leader_order(cfg, [0u32].as_ptr(), usize::MAX) },
        QPX_ERR_INVALID_ARGUMENT
    );

    let mut h = ptr::null_mut();
    assert_eq!(
        unsafe { qpx_replica_new(unaligned_cfg, ptr::null(), 0, 0, &mut h) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert_eq!(
        unsafe { qpx_replica_new(cfg, ptr::null(), 0, 0, unaligned_rep_out) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert_eq!(unsafe { qpx_replica_new(cfg, unaligned_records, 1, 0, &mut h) }, QPX_ERR_INVALID_ARGUMENT);
    let rec = qpx_bytes { ptr: b"x".as_ptr(), len: usize::MAX };
    assert_eq!(unsafe { qpx_replica_new(cfg, &rec, 1, 0, &mut h) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_replica_new(cfg, &rec, usize::MAX, 0, &mut h) }, QPX_ERR_INVALID_ARGUMENT);

    assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, &mut h) }, QPX_OK);
    unsafe { qpx_config_free(cfg) };
    let (mut net, mut commits) = (Vec::new(), Vec::new());
    unsafe { drain(&[h], 0, &mut net, &mut commits) };

    let mut id = 0;
    let mut a = empty_action();
    assert_eq!(unsafe { qpx_poll(unaligned_rep, &mut a) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_poll(h, unaligned_action) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_propose(h, 0, b"a".as_ptr(), 1, unaligned_u64) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_propose(h, 0, b"a".as_ptr(), usize::MAX, &mut id) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_handle_message(h, 0, b"a".as_ptr(), usize::MAX) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_commit_index(h, unaligned_u64) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_next_deadline(h, unaligned_u64) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_core_state(h, ptr::null_mut(), 0, unaligned_usize) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_metric(h, QPX_METRIC_SLOTS_DECIDED, unaligned_u64) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_last_error(ptr::null_mut(), 0, unaligned_usize) }, QPX_ERR_INVALID_ARGUMENT);

    // Empty committed payload exposes a canonical null pointer (never Rust's dangling 0x1).
    assert_eq!(unsafe { qpx_propose(h, 0, ptr::null(), 0, &mut id) }, QPX_OK);
    let mut saw_empty = false;
    loop {
        let mut last_persist = None;
        loop {
            let rc = unsafe { qpx_poll(h, &mut a) };
            if rc == QPX_EMPTY {
                break;
            }
            assert_eq!(rc, QPX_OK);
            if a.kind == QPX_ACTION_PERSIST {
                last_persist = Some(a.id);
            } else if a.kind == QPX_ACTION_COMMIT && a.count == 1 {
                let mut e = qpx_entry { origin: 0, incarnation: 0, id: 0, payload: empty_bytes() };
                assert_eq!(unsafe { qpx_action_entry(h, 0, &mut e) }, QPX_OK);
                assert_eq!(e.payload.len, 0);
                assert!(e.payload.ptr.is_null(), "empty qpx_bytes must expose null ptr, not dangling");
                saw_empty = true;
            }
        }
        let Some(pid) = last_persist else { break };
        assert_eq!(unsafe { qpx_persisted(h, 0, pid) }, QPX_OK);
    }
    assert!(saw_empty);
    unsafe { qpx_replica_free(h) };
}

#[test]
fn abi_version_reflects_v2_0() {
    assert_eq!((QPX_ABI_VERSION_MAJOR, QPX_ABI_VERSION_MINOR), (2, 0));
    assert_eq!(qpx_abi_version(), 0x0002_0000);
}

#[test]
fn content_cache_bytes_and_in_flight_slots_take_effect_over_abi() {
    let cfg = config(0, &[0]);
    assert_eq!(
        unsafe { qpx_config_set(cfg, QPX_CONFIG_CONTENT_CACHE_BYTES, u64::from(u32::MAX) + 1) },
        QPX_ERR_INVALID_ARGUMENT
    );
    // Explicit budget below max_batch_bytes (default 1 MiB) is rejected at replica creation.
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_CONTENT_CACHE_BYTES, 64) }, QPX_OK);
    assert_eq!(replica_from(cfg, &[]).0, QPX_ERR_INVALID_CONFIG);

    // 0 resets to the default derived budget, and valid u32 values succeed.
    let cfg = config(0, &[0]);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_CONTENT_CACHE_BYTES, 64) }, QPX_OK);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_CONTENT_CACHE_BYTES, 0) }, QPX_OK);
    let (rc, h) = replica_from(cfg, &[]);
    assert_eq!(rc, QPX_OK);

    let mut slots = 0;
    assert_eq!(unsafe { qpx_metric(h, QPX_METRIC_IN_FLIGHT_SLOTS, &mut slots) }, QPX_OK);
    assert_eq!(slots, 8);
    assert_eq!(unsafe { qpx_set_in_flight_slots(h, 4) }, QPX_OK);
    assert_eq!(unsafe { qpx_metric(h, QPX_METRIC_IN_FLIGHT_SLOTS, &mut slots) }, QPX_OK);
    assert_eq!(slots, 4);
    assert_eq!(unsafe { qpx_set_in_flight_slots(h, 0) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_set_in_flight_slots(h, 9) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_set_in_flight_slots(ptr::null_mut(), 4) }, QPX_ERR_INVALID_ARGUMENT);
    unsafe { qpx_replica_free(h) };
}

#[test]
fn outbound_classes_are_reported_on_send_and_then() {
    let members = [0, 1, 2];
    let r: Vec<_> = (0..N as u32).map(|i| unsafe { new_replica(i, &members) }).collect();
    let valid_classes = [QPX_OUTBOUND_CONTROL, QPX_OUTBOUND_CONSENSUS, QPX_OUTBOUND_BULK];

    unsafe fn drain_checking(
        h: *mut qpx_replica,
        valid_classes: &[u32; 3],
        net: &mut Vec<(u32, Vec<u8>)>,
        saw_send: &mut bool,
        saw_then: &mut bool,
    ) {
        let mut last_persist = None;
        loop {
            let mut act = empty_action();
            let rc = unsafe { qpx_poll(h, &mut act) };
            if rc == QPX_EMPTY {
                break;
            }
            assert_eq!(rc, QPX_OK);
            let mut cls = 0;
            if act.kind != QPX_ACTION_PERSIST {
                assert_eq!(unsafe { qpx_action_then_class(h, 0, &mut cls) }, QPX_ERR_INVALID_ARGUMENT);
            }
            match act.kind {
                QPX_ACTION_SEND => {
                    assert!(valid_classes.contains(&act.flags), "unexpected send flags {}", act.flags);
                    *saw_send = true;
                    net.push((act.peer, copy_frame(act.head, act.tail)));
                }
                QPX_ACTION_PERSIST => {
                    for k in 0..act.then_count {
                        let (mut to, mut head, mut tail) = (0, empty_bytes(), empty_bytes());
                        assert_eq!(unsafe { qpx_action_then(h, k, &mut to, &mut head, &mut tail) }, QPX_OK);
                        assert_eq!(unsafe { qpx_action_then_class(h, k, &mut cls) }, QPX_OK);
                        assert!(valid_classes.contains(&cls), "unexpected then class {cls}");
                        *saw_then = true;
                        net.push((to, copy_frame(head, tail)));
                    }
                    assert_eq!(
                        unsafe { qpx_action_then_class(h, act.then_count, &mut cls) },
                        QPX_ERR_INVALID_ARGUMENT
                    );
                    last_persist = Some(act.id);
                }
                _ => {}
            }
        }
        if let Some(pid) = last_persist {
            assert_eq!(unsafe { qpx_persisted(h, 0, pid) }, QPX_OK);
            unsafe { drain_checking(h, valid_classes, net, saw_send, saw_then) };
        }
    }

    let mut net = Vec::new();
    let mut saw_send_class = false;
    let mut saw_then_class = false;
    for &h in &r {
        unsafe { drain_checking(h, &valid_classes, &mut net, &mut saw_send_class, &mut saw_then_class) };
    }
    let mut id = 0;
    assert_eq!(unsafe { qpx_propose(r[2], 0, b"hello".as_ptr(), 5, &mut id) }, QPX_OK);
    unsafe { drain_checking(r[2], &valid_classes, &mut net, &mut saw_send_class, &mut saw_then_class) };
    while !net.is_empty() {
        let (to, msg) = net.remove(0);
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, msg.as_ptr(), msg.len()) }, QPX_OK);
        unsafe {
            drain_checking(
                r[to as usize],
                &valid_classes,
                &mut net,
                &mut saw_send_class,
                &mut saw_then_class,
            );
        }
    }
    assert!(saw_send_class && saw_then_class, "send={saw_send_class} then={saw_then_class}");
    assert_eq!(unsafe { qpx_action_then_class(r[0], 0, ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    for h in r {
        unsafe { qpx_replica_free(h) };
    }
}

#[test]
fn abi_v0_14_parity_queries_headers_leader_order_and_recovery() {
    let members = [0u32, 1, 2];
    let r: Vec<_> = (0..N as u32).map(|i| unsafe { new_replica(i, &members) }).collect();
    let mut net = Vec::new();
    let mut seen = vec![Vec::new(); N];
    for (i, s) in seen.iter_mut().enumerate() {
        unsafe { drain(&r, i, &mut net, s) };
    }

    // Incarnation, emitted_index, wire_cluster_id, members_count, member.
    let (mut inc, mut emitted, mut count) = (0u64, 99u64, 0usize);
    let mut wire_id = [0u8; 16];
    assert_eq!(unsafe { qpx_incarnation(r[0], &mut inc) }, QPX_OK);
    assert_eq!(inc, 1);
    assert_eq!(unsafe { qpx_emitted_index(r[0], &mut emitted) }, QPX_OK);
    assert_eq!(emitted, 0);
    assert_eq!(unsafe { qpx_wire_cluster_id(r[0], wire_id.as_mut_ptr()) }, QPX_OK);
    assert_eq!(&wire_id[..8], b"rust-c-a");
    assert_eq!(unsafe { qpx_members_count(r[0], &mut count) }, QPX_OK);
    assert_eq!(count, 3);
    let mut mv = qpx_member_view {
        id: 99,
        has_round_trip: 1,
        has_committed: 1,
        has_last_heard: 1,
        reserved: 0,
        round_trip_ns: 0,
        committed: 0,
        last_heard_ns: 0,
    };
    assert_eq!(unsafe { qpx_member(r[0], 0, &mut mv) }, QPX_OK);
    assert_eq!(mv.id, 0);
    assert_eq!(mv.has_committed, 1);
    assert_eq!(mv.committed, 0);
    assert_eq!(unsafe { qpx_member(r[0], 3, &mut mv) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(last_error().contains("out of bounds"), "{}", last_error());

    // Large proposal (>1024 B) produces a 2-segment frame and valid Wire v5 header for qpx_peek_header.
    let big = vec![0xABu8; 2048];
    let mut id = 0u64;
    assert_eq!(unsafe { qpx_propose(r[0], 0, big.as_ptr(), big.len(), &mut id) }, QPX_OK);
    unsafe { drain(&r, 0, &mut net, &mut seen[0]) };
    assert!(!net.is_empty());
    let mut hdr = qpx_packet_header {
        cluster_id: [0; 16],
        commit_index: 0,
        from: 0,
        to: 0,
        msg_count: 0,
        version: 0,
        flags: 0,
        is_broadcast: 0,
        outbound_class: 0,
        reserved: [0; 2],
        from_incarnation: 0,
    };
    assert_eq!(unsafe { qpx_peek_header(net[0].1.as_ptr(), net[0].1.len(), &mut hdr) }, QPX_OK);
    assert_eq!(hdr.version, 5);
    assert_eq!(hdr.cluster_id, wire_id);
    assert_eq!(hdr.from, 0);
    assert_eq!(hdr.from_incarnation, 1);
    assert!(hdr.msg_count >= 1);
    assert!(
        [QPX_OUTBOUND_CONTROL, QPX_OUTBOUND_CONSENSUS, QPX_OUTBOUND_BULK]
            .contains(&u32::from(hdr.outbound_class))
    );
    assert_eq!(unsafe { qpx_peek_header(b"bad".as_ptr(), 3, &mut hdr) }, QPX_EMPTY);
    assert_eq!(unsafe { qpx_peek_header(ptr::null(), 0, &mut hdr) }, QPX_EMPTY);
    assert_eq!(unsafe { qpx_peek_header(ptr::null(), 4, &mut hdr) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(
        unsafe { qpx_peek_header(net[0].1.as_ptr(), net[0].1.len(), ptr::null_mut()) },
        QPX_ERR_INVALID_ARGUMENT
    );

    // Deliver messages until slot 0 is committed, then compact and test recover_new_cluster.
    while !net.is_empty() {
        let (to, msg) = net.remove(0);
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, msg.as_ptr(), msg.len()) }, QPX_OK);
        unsafe { drain(&r, to as usize, &mut net, &mut seen[to as usize]) };
    }
    assert_eq!(unsafe { qpx_emitted_index(r[0], &mut emitted) }, QPX_OK);
    assert_eq!(emitted, 1);

    let mut order_id = 0u64;
    let new_order = [2u32, 0, 1];
    assert_eq!(
        unsafe { qpx_propose_leader_order(r[0], 0, new_order.as_ptr(), new_order.len(), &mut order_id) },
        QPX_OK
    );
    unsafe { drain(&r, 0, &mut net, &mut seen[0]) };
    while !net.is_empty() {
        let (to, msg) = net.remove(0);
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, msg.as_ptr(), msg.len()) }, QPX_OK);
        unsafe { drain(&r, to as usize, &mut net, &mut seen[to as usize]) };
    }
    assert_eq!(unsafe { qpx_emitted_index(r[0], &mut emitted) }, QPX_OK);
    assert!(emitted >= 2);

    let mut cs_len = 0usize;
    assert_eq!(unsafe { qpx_core_state(r[0], ptr::null_mut(), 0, &mut cs_len) }, QPX_BUFFER_TOO_SMALL);
    let mut cs = vec![0u8; cs_len];
    assert_eq!(unsafe { qpx_core_state(r[0], cs.as_mut_ptr(), cs.len(), &mut cs_len) }, QPX_OK);

    // Recover into a new cluster id.
    let new_cluster = *b"new-c-abi-clust1";
    let seed = [9u8; 32];
    let new_members = [10u32];
    let mut new_cfg = ptr::null_mut();
    assert_eq!(
        unsafe {
            qpx_config_new(new_cluster.as_ptr(), 10, new_members.as_ptr(), 1, seed.as_ptr(), &mut new_cfg)
        },
        QPX_OK
    );
    let mut rec_h = ptr::null_mut();
    assert_eq!(
        unsafe { qpx_recover_new_cluster(new_cfg, emitted - 1, cs.as_ptr(), cs.len(), 0, &mut rec_h) },
        QPX_OK
    );
    unsafe { qpx_config_free(new_cfg) };
    let mut rec_emitted = 0u64;
    while unsafe { qpx_poll(rec_h, &mut empty_action()) } == QPX_OK {}
    assert_eq!(unsafe { qpx_emitted_index(rec_h, &mut rec_emitted) }, QPX_OK);
    assert_eq!(rec_emitted, emitted);

    // Invalid pointers on new symbols return QPX_ERR_INVALID_ARGUMENT and populate LAST_ERROR.
    assert_eq!(unsafe { qpx_incarnation(r[0], ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_emitted_index(r[0], ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_wire_cluster_id(r[0], ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_members_count(r[0], ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_member(r[0], 0, ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(
        unsafe { qpx_propose_leader_order(r[0], 0, new_order.as_ptr(), 3, ptr::null_mut()) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert_eq!(
        unsafe { qpx_recover_new_cluster(ptr::null(), 0, cs.as_ptr(), cs.len(), 0, &mut rec_h) },
        QPX_ERR_INVALID_ARGUMENT
    );

    unsafe { qpx_replica_free(rec_h) };
    for h in r {
        unsafe { qpx_replica_free(h) };
    }
}

#[test]
fn two_segment_borrowed_frames_peek_classes_and_recovery_errors() {
    let members = [0u32, 1, 2];
    let r: Vec<_> = (0..N as u32).map(|i| unsafe { new_replica(i, &members) }).collect();
    struct ProbeState {
        net: Vec<(u32, Vec<u8>)>,
        disks: Vec<Vec<Vec<u8>>>,
        committed: Vec<Vec<Vec<u8>>>,
        saw_record_tail: bool,
        saw_then_tail: bool,
        saw_send_tail: bool,
        seen_classes: [bool; 4],
    }

    let mut st = ProbeState {
        net: Vec::new(),
        disks: vec![Vec::new(); N],
        committed: vec![Vec::new(); N],
        saw_record_tail: false,
        saw_then_tail: false,
        saw_send_tail: false,
        seen_classes: [false; 4],
    };

    unsafe fn step_drain(r: &[*mut qpx_replica], i: usize, st: &mut ProbeState) {
        let mut persist_ids = Vec::new();
        loop {
            let mut act = empty_action();
            let rc = unsafe { qpx_poll(r[i], &mut act) };
            if rc == QPX_EMPTY {
                break;
            }
            assert_eq!(rc, QPX_OK);
            match act.kind {
                QPX_ACTION_SEND => {
                    if act.tail.len > 0 {
                        assert!(!act.head.ptr.is_null() && !act.tail.ptr.is_null());
                        st.saw_send_tail = true;
                    }
                    let frame = copy_frame(act.head, act.tail);
                    let mut hdr = qpx_packet_header {
                        cluster_id: [0; 16],
                        commit_index: 0,
                        from: 0,
                        to: 0,
                        msg_count: 0,
                        version: 0,
                        flags: 0,
                        is_broadcast: 0,
                        outbound_class: 0,
                        reserved: [0; 2],
                        from_incarnation: 0,
                    };
                    assert_eq!(unsafe { qpx_peek_header(frame.as_ptr(), frame.len(), &mut hdr) }, QPX_OK);
                    assert_eq!(u32::from(hdr.outbound_class), act.flags);
                    st.seen_classes[usize::from(hdr.outbound_class)] = true;
                    st.net.push((act.peer, frame));
                }
                QPX_ACTION_PERSIST => {
                    if act.flags & QPX_PERSIST_REPLACE != 0 {
                        st.disks[i].clear();
                    }
                    for k in 0..act.count {
                        let (mut head, mut tail) = (empty_bytes(), empty_bytes());
                        assert_eq!(unsafe { qpx_action_record(r[i], k, &mut head, &mut tail) }, QPX_OK);
                        if tail.len > 0 {
                            assert!(!head.ptr.is_null() && !tail.ptr.is_null());
                            st.saw_record_tail = true;
                        }
                        st.disks[i].push(copy_frame(head, tail));
                    }
                    for k in 0..act.then_count {
                        let (mut to, mut head, mut tail) = (0, empty_bytes(), empty_bytes());
                        let mut cls = 0;
                        assert_eq!(
                            unsafe { qpx_action_then(r[i], k, &mut to, &mut head, &mut tail) },
                            QPX_OK
                        );
                        assert_eq!(unsafe { qpx_action_then_class(r[i], k, &mut cls) }, QPX_OK);
                        if tail.len > 0 {
                            assert!(!head.ptr.is_null() && !tail.ptr.is_null());
                            st.saw_then_tail = true;
                        }
                        let frame = copy_frame(head, tail);
                        let mut hdr = qpx_packet_header {
                            cluster_id: [0; 16],
                            commit_index: 0,
                            from: 0,
                            to: 0,
                            msg_count: 0,
                            version: 0,
                            flags: 0,
                            is_broadcast: 0,
                            outbound_class: 0,
                            reserved: [0; 2],
                            from_incarnation: 0,
                        };
                        assert_eq!(unsafe { qpx_peek_header(frame.as_ptr(), frame.len(), &mut hdr) }, QPX_OK);
                        assert_eq!(u32::from(hdr.outbound_class), cls);
                        st.seen_classes[usize::from(hdr.outbound_class)] = true;
                        st.net.push((to, frame));
                    }
                    persist_ids.push(act.id);
                }
                QPX_ACTION_COMMIT => {
                    for k in 0..act.count {
                        let mut e = qpx_entry { origin: 0, incarnation: 0, id: 0, payload: empty_bytes() };
                        assert_eq!(unsafe { qpx_action_entry(r[i], k, &mut e) }, QPX_OK);
                        st.committed[i].push(copy(e.payload));
                    }
                }
                _ => {}
            }
        }
        for id in persist_ids {
            assert_eq!(unsafe { qpx_persisted(r[i], 0, id) }, QPX_OK);
            unsafe { step_drain(r, i, st) };
        }
    }

    for i in 0..N {
        unsafe { step_drain(&r, i, &mut st) };
    }

    // Propose a small entry (`Consensus`) and a >1024 B entry (`Bulk` Data + 2-segment Frame),
    // and trigger a timeout (`Control` probe/heartbeat) so all 3 outbound classes + 2-segment
    // pointers are observed across `qpx_action`, `qpx_action_record`, and `qpx_action_then`.
    let mut id = 0u64;
    assert_eq!(unsafe { qpx_propose(r[1], 0, b"small".as_ptr(), 5, &mut id) }, QPX_OK);
    unsafe { step_drain(&r, 1, &mut st) };
    let large_payload = vec![0x5Au8; 2048];
    assert_eq!(unsafe { qpx_propose(r[1], 0, large_payload.as_ptr(), large_payload.len(), &mut id) }, QPX_OK);
    unsafe { step_drain(&r, 1, &mut st) };
    assert_eq!(unsafe { qpx_handle_timeout(r[1], 10_000_000_000) }, QPX_OK);
    unsafe { step_drain(&r, 1, &mut st) };
    while !st.net.is_empty() {
        let (to, msg) = st.net.remove(0);
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, msg.as_ptr(), msg.len()) }, QPX_OK);
        unsafe { step_drain(&r, to as usize, &mut st) };
    }
    assert!(st.saw_record_tail, "expected 2-segment tail > 0 on qpx_action_record");
    assert!(
        st.saw_send_tail || st.saw_then_tail,
        "expected 2-segment tail > 0 on qpx_action or qpx_action_then (send={}, then={})",
        st.saw_send_tail,
        st.saw_then_tail
    );
    assert!(st.seen_classes[QPX_OUTBOUND_CONTROL as usize], "expected QPX_OUTBOUND_CONTROL");
    assert!(st.seen_classes[QPX_OUTBOUND_CONSENSUS as usize], "expected QPX_OUTBOUND_CONSENSUS");
    assert!(st.seen_classes[QPX_OUTBOUND_BULK as usize], "expected QPX_OUTBOUND_BULK");
    for (i, c) in st.committed.iter().enumerate() {
        assert!(c.iter().any(|p| p == &large_payload), "replica {i} missed 2048B payload");
    }

    // Verify malformed / truncated packets yield QPX_EMPTY on qpx_peek_header.
    let mut hdr = qpx_packet_header {
        cluster_id: [0; 16],
        commit_index: 0,
        from: 0,
        to: 0,
        msg_count: 0,
        version: 0,
        flags: 0,
        is_broadcast: 0,
        outbound_class: 0,
        reserved: [0; 2],
        from_incarnation: 0,
    };
    let mut bad_ver = [0u8; 38];
    bad_ver[0..2].copy_from_slice(b"QP");
    bad_ver[2] = 3; // Wire v3
    bad_ver[36] = 1;
    assert_eq!(unsafe { qpx_peek_header(bad_ver.as_ptr(), bad_ver.len(), &mut hdr) }, QPX_EMPTY);

    // Compact and verify qpx_recover_new_cluster error paths.
    let emitted = {
        let mut e = 0u64;
        assert_eq!(unsafe { qpx_emitted_index(r[0], &mut e) }, QPX_OK);
        e
    };
    let mut cs_len = 0usize;
    assert_eq!(unsafe { qpx_core_state(r[0], ptr::null_mut(), 0, &mut cs_len) }, QPX_BUFFER_TOO_SMALL);
    let mut cs = vec![0u8; cs_len];
    assert_eq!(unsafe { qpx_core_state(r[0], cs.as_mut_ptr(), cs.len(), &mut cs_len) }, QPX_OK);

    // 1. Matching cluster_id -> QPX_ERR_INVALID_CONFIG.
    let same_cfg = config(10, &[10]);
    let mut out_rec = ptr::null_mut();
    assert_eq!(
        unsafe { qpx_recover_new_cluster(same_cfg, emitted - 1, cs.as_ptr(), cs.len(), 0, &mut out_rec) },
        QPX_ERR_INVALID_CONFIG
    );
    unsafe { qpx_config_free(same_cfg) };

    // 2. Invalid new_cfg (duplicate members) -> QPX_ERR_INVALID_CONFIG.
    let mut bad_cfg = ptr::null_mut();
    let dup = [10u32, 10u32];
    let seed = [5u8; 32];
    assert_eq!(
        unsafe {
            qpx_config_new(
                b"new-c-abi-clust1".as_ptr(),
                10,
                dup.as_ptr(),
                dup.len(),
                seed.as_ptr(),
                &mut bad_cfg,
            )
        },
        QPX_OK
    );
    assert_eq!(
        unsafe { qpx_recover_new_cluster(bad_cfg, emitted - 1, cs.as_ptr(), cs.len(), 0, &mut out_rec) },
        QPX_ERR_INVALID_CONFIG
    );
    unsafe { qpx_config_free(bad_cfg) };

    // 3. Corrupt old_core_state / mismatched through -> QPX_ERR_INVALID_CORE_STATE.
    let mut good_cfg = ptr::null_mut();
    let single = [10u32];
    assert_eq!(
        unsafe {
            qpx_config_new(b"new-c-abi-clust1".as_ptr(), 10, single.as_ptr(), 1, seed.as_ptr(), &mut good_cfg)
        },
        QPX_OK
    );
    assert_eq!(
        unsafe { qpx_recover_new_cluster(good_cfg, emitted - 1, b"corrupt".as_ptr(), 7, 0, &mut out_rec) },
        QPX_ERR_INVALID_CORE_STATE
    );
    assert_eq!(
        unsafe { qpx_recover_new_cluster(good_cfg, emitted, cs.as_ptr(), cs.len(), 0, &mut out_rec) },
        QPX_ERR_INVALID_CORE_STATE
    );
    assert_eq!(
        unsafe { qpx_recover_new_cluster(good_cfg, u64::MAX, cs.as_ptr(), cs.len(), 0, &mut out_rec) },
        QPX_ERR_INVALID_CORE_STATE
    );
    unsafe { qpx_config_free(good_cfg) };

    // Restart node 0 from its 2-segment durable records to prove record integrity across FFI.
    let rec_ptrs: Vec<qpx_bytes> =
        st.disks[0].iter().map(|b| qpx_bytes { ptr: b.as_ptr(), len: b.len() }).collect();
    let (rc, restarted) = replica_from(config(0, &members), &rec_ptrs);
    assert_eq!(rc, QPX_OK);
    let mut inc = 0u64;
    assert_eq!(unsafe { qpx_incarnation(restarted, &mut inc) }, QPX_OK);
    assert_eq!(inc, 2);
    unsafe { qpx_replica_free(restarted) };

    for h in r {
        unsafe { qpx_replica_free(h) };
    }
}

#[test]
fn is_idle_tracks_quiescence_undrained_actions_timers_and_fencing() {
    let (rc, h) = replica_from(config(0, &[0]), &[]);
    assert_eq!(rc, QPX_OK);

    let mut idle = 99u8;
    let mut backing = [0u64; 2];
    let unaligned_rep = (backing.as_mut_ptr() as *mut u8).wrapping_add(1).cast::<qpx_replica>();
    assert_eq!(unsafe { qpx_is_idle(h, ptr::null_mut()) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(last_error().contains("invalid argument"), "{}", last_error());
    assert_eq!(unsafe { qpx_is_idle(ptr::null_mut(), &mut idle) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_is_idle(unaligned_rep, &mut idle) }, QPX_ERR_INVALID_ARGUMENT);

    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 0, "undrained startup Persist must keep qpx_is_idle == 0");

    let mut act = empty_action();
    assert_eq!(unsafe { qpx_poll(h, &mut act) }, QPX_OK);
    assert_eq!(act.kind, QPX_ACTION_PERSIST);
    let startup_pid = act.id;
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 0);
    assert_eq!(unsafe { qpx_poll(h, &mut act) }, QPX_EMPTY);
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 0, "unacked startup Persist in gate must keep qpx_is_idle == 0");

    assert_eq!(unsafe { qpx_persisted(h, 0, startup_pid) }, QPX_OK);
    assert_eq!(unsafe { qpx_poll(h, &mut act) }, QPX_EMPTY);
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 1);
    let mut deadline = 0u64;
    assert_eq!(unsafe { qpx_next_deadline(h, &mut deadline) }, QPX_EMPTY);

    let mut write_id = 0u64;
    assert_eq!(unsafe { qpx_propose(h, 5, b"x".as_ptr(), 1, &mut write_id) }, QPX_OK);
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 0);
    let (mut net, mut commits) = (Vec::new(), Vec::new());
    unsafe { drain(&[h], 0, &mut net, &mut commits) };
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 1);

    let mut read_id = 0u64;
    assert_eq!(unsafe { qpx_read_barrier(h, 10, &mut read_id) }, QPX_OK);
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 0, "undrained ReadReady in queue must keep qpx_is_idle == 0");
    assert_eq!(unsafe { qpx_poll(h, &mut act) }, QPX_OK);
    assert_eq!((act.kind, act.id), (QPX_ACTION_READ_READY, read_id));
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 0, "must stay non-idle until qpx_poll returns QPX_EMPTY");
    assert_eq!(unsafe { qpx_poll(h, &mut act) }, QPX_EMPTY);
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 1);

    let mut prop_id = 0u64;
    assert_eq!(unsafe { qpx_propose(h, 20, b"fail".as_ptr(), 4, &mut prop_id) }, QPX_OK);
    assert_eq!(unsafe { qpx_poll(h, &mut act) }, QPX_OK);
    assert_eq!(act.kind, QPX_ACTION_PERSIST);
    let fail_pid = act.id;
    assert_eq!(unsafe { qpx_poll(h, &mut act) }, QPX_EMPTY);
    let _ = fail_pid;
    assert_eq!(unsafe { qpx_storage_failed(h, 21) }, QPX_OK);
    while unsafe { qpx_poll(h, &mut act) } == QPX_OK {}
    assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
    assert_eq!(idle, 0, "fenced replica must remain non-idle");
    assert_eq!(unsafe { qpx_next_deadline(h, &mut deadline) }, QPX_EMPTY);
    unsafe { qpx_replica_free(h) };

    let members = [0u32, 1, 2];
    let r: Vec<_> = members
        .iter()
        .map(|&id| {
            let cfg = config(id, &members);
            assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_PLACEMENT, 1) }, QPX_OK);
            let (rc, h) = replica_from(cfg, &[]);
            assert_eq!(rc, QPX_OK);
            h
        })
        .collect();
    let mut net = Vec::new();
    let mut commits = vec![Vec::new(); 3];
    for (i, c) in commits.iter_mut().enumerate() {
        unsafe { drain(&r, i, &mut net, c) };
    }
    let mut id = 0u64;
    assert_eq!(unsafe { qpx_propose(r[0], 1_000_000_000, b"place".as_ptr(), 5, &mut id) }, QPX_OK);
    unsafe { drain(&r, 0, &mut net, &mut commits[0]) };
    while !net.is_empty() {
        let (to, msg) = net.remove(0);
        assert_eq!(
            unsafe { qpx_handle_message(r[to as usize], 1_000_000_000, msg.as_ptr(), msg.len()) },
            QPX_OK
        );
        unsafe { drain(&r, to as usize, &mut net, &mut commits[to as usize]) };
    }
    for &h in &r {
        assert_eq!(unsafe { qpx_next_deadline(h, &mut deadline) }, QPX_OK);
        assert_eq!(unsafe { qpx_is_idle(h, &mut idle) }, QPX_OK);
        assert_eq!(idle, 0, "active placement timer must keep qpx_is_idle == 0");
        unsafe { qpx_replica_free(h) };
    }
}

#[test]
fn note_peer_rtt_updates_member_rtt_without_requiring_drain() {
    let members = [0u32, 1, 2];
    let cfg = config(0, &members);
    assert_eq!(unsafe { qpx_config_set(cfg, QPX_CONFIG_PLACEMENT, 1) }, QPX_OK);
    let (rc, h) = replica_from(cfg, &[]);
    assert_eq!(rc, QPX_OK);

    let mut backing = [0u64; 2];
    let unaligned_rep = (backing.as_mut_ptr() as *mut u8).wrapping_add(1).cast::<qpx_replica>();
    assert_eq!(unsafe { qpx_note_peer_rtt(ptr::null_mut(), 0, 1, 100) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(last_error().contains("invalid argument"), "{}", last_error());
    assert_eq!(unsafe { qpx_note_peer_rtt(unaligned_rep, 0, 1, 100) }, QPX_ERR_INVALID_ARGUMENT);

    let (mut net, mut commits) = (Vec::new(), Vec::new());
    unsafe { drain(&[h], 0, &mut net, &mut commits) };

    let mut id = 0u64;
    assert_eq!(unsafe { qpx_propose(h, 10_000_000_000, b"undrained".as_ptr(), 9, &mut id) }, QPX_OK);
    assert_eq!(unsafe { qpx_note_peer_rtt(h, 10_000_000_000, 1, 15_000_000) }, QPX_OK);
    assert_eq!(unsafe { qpx_note_peer_rtt(h, 9_000_000_000, 1, 999_000_000) }, QPX_OK);
    assert_eq!(unsafe { qpx_note_peer_rtt(h, 10_000_000_000, 0, 5_000_000) }, QPX_OK);

    let mut mv = qpx_member_view {
        id: 0,
        has_round_trip: 0,
        has_committed: 0,
        has_last_heard: 0,
        reserved: 0,
        round_trip_ns: 0,
        committed: 0,
        last_heard_ns: 0,
    };
    assert_eq!(unsafe { qpx_member(h, 0, &mut mv) }, QPX_OK);
    assert_eq!((mv.id, mv.has_round_trip), (0, 0));
    assert_eq!(unsafe { qpx_member(h, 1, &mut mv) }, QPX_OK);
    assert_eq!((mv.id, mv.has_round_trip, mv.round_trip_ns), (1, 1, 15_000_000));
    assert_eq!(unsafe { qpx_member(h, 2, &mut mv) }, QPX_OK);
    assert_eq!((mv.id, mv.has_round_trip), (2, 0));

    let mut act = empty_action();
    let mut fail_pid = None;
    while unsafe { qpx_poll(h, &mut act) } == QPX_OK {
        if act.kind == QPX_ACTION_PERSIST {
            fail_pid = Some(act.id);
        }
    }
    assert!(fail_pid.is_some());
    assert_eq!(unsafe { qpx_storage_failed(h, 10_000_000_001) }, QPX_OK);
    while unsafe { qpx_poll(h, &mut act) } == QPX_OK {}
    assert_eq!(unsafe { qpx_note_peer_rtt(h, 11_000_000_000, 2, 12_000_000) }, QPX_OK);
    assert_eq!(unsafe { qpx_member(h, 2, &mut mv) }, QPX_OK);
    assert_eq!((mv.id, mv.has_round_trip), (2, 0));

    unsafe { qpx_replica_free(h) };
}

unsafe fn read_core_state(h: *mut qpx_replica) -> Vec<u8> {
    let mut len = 0usize;
    assert_eq!(unsafe { qpx_core_state(h, ptr::null_mut(), 0, &mut len) }, QPX_BUFFER_TOO_SMALL);
    assert!(len > 0);
    let mut buf = vec![0u8; len];
    assert_eq!(unsafe { qpx_core_state(h, buf.as_mut_ptr(), buf.len(), &mut len) }, QPX_OK);
    buf.truncate(len);
    buf
}

#[test]
fn install_snapshot_adopts_on_lagging_replica_and_continues_committing() {
    let members = [0u32, 1, 2];
    let r: Vec<_> = (0..N as u32).map(|i| unsafe { new_replica(i, &members) }).collect();
    let mut net = Vec::new();
    let mut commits = vec![Vec::new(); N];
    for (i, c) in commits.iter_mut().enumerate() {
        unsafe { drain(&r, i, &mut net, c) };
    }

    // Advance nodes 0 and 1 through two commits while withholding messages to lagging replica 2.
    let mut id = 0u64;
    assert_eq!(unsafe { qpx_propose(r[0], 0, b"snap-one".as_ptr(), 8, &mut id) }, QPX_OK);
    unsafe { drain(&r, 0, &mut net, &mut commits[0]) };
    while !net.is_empty() {
        let (to, msg) = net.remove(0);
        if to == 2 {
            continue;
        }
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, msg.as_ptr(), msg.len()) }, QPX_OK);
        unsafe { drain(&r, to as usize, &mut net, &mut commits[to as usize]) };
    }
    let early_cs = unsafe { read_core_state(r[0]) };

    assert_eq!(unsafe { qpx_propose(r[0], 0, b"snap-two".as_ptr(), 8, &mut id) }, QPX_OK);
    unsafe { drain(&r, 0, &mut net, &mut commits[0]) };
    while !net.is_empty() {
        let (to, msg) = net.remove(0);
        if to == 2 {
            continue;
        }
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, msg.as_ptr(), msg.len()) }, QPX_OK);
        unsafe { drain(&r, to as usize, &mut net, &mut commits[to as usize]) };
    }

    let (mut ci0, mut em0, mut ci2) = (0u64, 0u64, 99u64);
    assert_eq!(unsafe { qpx_commit_index(r[0], &mut ci0) }, QPX_OK);
    assert_eq!(unsafe { qpx_emitted_index(r[0], &mut em0) }, QPX_OK);
    assert_eq!(ci0, 2);
    assert_eq!(em0, 2);
    assert_eq!(unsafe { qpx_commit_index(r[2], &mut ci2) }, QPX_OK);
    assert_eq!(ci2, 0);

    let cs = unsafe { read_core_state(r[0]) };
    let through = em0 - 1;
    assert_eq!(unsafe { qpx_install_snapshot(r[2], 0, through, cs.as_ptr(), cs.len()) }, QPX_OK);

    // Draining after snapshot installation must emit a replace-checkpoint persist and clear queue.
    let mut saw_replace_persist = false;
    let mut last_persist = None;
    loop {
        let mut act = empty_action();
        let rc = unsafe { qpx_poll(r[2], &mut act) };
        if rc == QPX_EMPTY {
            break;
        }
        assert_eq!(rc, QPX_OK);
        match act.kind {
            QPX_ACTION_PERSIST => {
                if act.flags & QPX_PERSIST_REPLACE != 0 {
                    saw_replace_persist = true;
                }
                for k in 0..act.then_count {
                    let (mut to, mut head, mut tail) = (0, empty_bytes(), empty_bytes());
                    assert_eq!(unsafe { qpx_action_then(r[2], k, &mut to, &mut head, &mut tail) }, QPX_OK);
                    net.push((to, copy_frame(head, tail)));
                }
                last_persist = Some(act.id);
            }
            QPX_ACTION_SEND => net.push((act.peer, copy_frame(act.head, act.tail))),
            _ => {}
        }
    }
    assert!(saw_replace_persist, "qpx_install_snapshot must emit QPX_PERSIST_REPLACE");
    if let Some(pid) = last_persist {
        assert_eq!(unsafe { qpx_persisted(r[2], 0, pid) }, QPX_OK);
        unsafe { drain(&r, 2, &mut net, &mut commits[2]) };
    }

    let mut em2 = 0u64;
    assert_eq!(unsafe { qpx_commit_index(r[2], &mut ci2) }, QPX_OK);
    assert_eq!(unsafe { qpx_emitted_index(r[2], &mut em2) }, QPX_OK);
    assert_eq!(ci2, em0);
    assert_eq!(em2, em0);

    // Stale or already-covered snapshots return QPX_IGNORED without error.
    assert_eq!(unsafe { qpx_install_snapshot(r[2], 0, through, cs.as_ptr(), cs.len()) }, QPX_IGNORED);
    assert_eq!(unsafe { qpx_install_snapshot(r[2], 0, 0, early_cs.as_ptr(), early_cs.len()) }, QPX_IGNORED);
    assert_eq!(unsafe { qpx_install_snapshot(r[0], 0, through, cs.as_ptr(), cs.len()) }, QPX_IGNORED);

    // Confirm the cluster (including the snapshot-installed replica) continues committing.
    assert_eq!(unsafe { qpx_propose(r[2], 0, b"after-snap".as_ptr(), 10, &mut id) }, QPX_OK);
    unsafe { drain(&r, 2, &mut net, &mut commits[2]) };
    while !net.is_empty() {
        let (to, msg) = net.remove(0);
        assert_eq!(unsafe { qpx_handle_message(r[to as usize], 0, msg.as_ptr(), msg.len()) }, QPX_OK);
        unsafe { drain(&r, to as usize, &mut net, &mut commits[to as usize]) };
    }
    for (i, &h) in r.iter().enumerate() {
        let mut ci = 0u64;
        assert_eq!(unsafe { qpx_commit_index(h, &mut ci) }, QPX_OK);
        assert_eq!(ci, 3, "replica {i} commit index");
        assert!(commits[i].iter().any(|p| p == b"after-snap"), "replica {i} missing post-snapshot commit");
        unsafe { qpx_replica_free(h) };
    }
}

#[test]
fn install_snapshot_rejects_invalid_arguments_and_corrupt_state() {
    let (rc, h) = replica_from(config(0, &[0]), &[]);
    assert_eq!(rc, QPX_OK);

    // Startup persist is still undrained.
    assert_eq!(unsafe { qpx_install_snapshot(h, 0, 0, b"x".as_ptr(), 1) }, QPX_ERR_NOT_DRAINED);

    let (mut net, mut commits) = (Vec::new(), Vec::new());
    unsafe { drain(&[h], 0, &mut net, &mut commits) };

    let mut id = 0u64;
    assert_eq!(unsafe { qpx_propose(h, 0, b"seed".as_ptr(), 4, &mut id) }, QPX_OK);
    unsafe { drain(&[h], 0, &mut net, &mut commits) };
    let cs = unsafe { read_core_state(h) };

    let mut backing = [0u64; 2];
    let unaligned_rep = (backing.as_mut_ptr() as *mut u8).wrapping_add(1).cast::<qpx_replica>();

    assert_eq!(
        unsafe { qpx_install_snapshot(ptr::null_mut(), 0, 0, cs.as_ptr(), cs.len()) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert!(!last_error().is_empty());

    assert_eq!(
        unsafe { qpx_install_snapshot(unaligned_rep, 0, 0, cs.as_ptr(), cs.len()) },
        QPX_ERR_INVALID_ARGUMENT
    );
    assert!(!last_error().is_empty());

    assert_eq!(unsafe { qpx_install_snapshot(h, 0, 0, ptr::null(), 4) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(!last_error().is_empty());

    assert_eq!(unsafe { qpx_install_snapshot(h, 0, 0, b"x".as_ptr(), usize::MAX) }, QPX_ERR_INVALID_ARGUMENT);
    assert!(!last_error().is_empty());

    assert_eq!(unsafe { qpx_install_snapshot(h, 0, 0, b"corrupt".as_ptr(), 7) }, QPX_ERR_INVALID_CORE_STATE);
    assert!(!last_error().is_empty());

    assert_eq!(unsafe { qpx_install_snapshot(h, 0, 0, ptr::null(), 0) }, QPX_ERR_INVALID_CORE_STATE);
    assert!(!last_error().is_empty());

    // Valid core state covering slot 0 passed with mismatched through=1 is invalid.
    assert_eq!(unsafe { qpx_install_snapshot(h, 0, 1, cs.as_ptr(), cs.len()) }, QPX_ERR_INVALID_CORE_STATE);
    assert!(!last_error().is_empty());

    // Undrained handle after propose rejects with QPX_ERR_NOT_DRAINED.
    assert_eq!(unsafe { qpx_propose(h, 0, b"next".as_ptr(), 4, &mut id) }, QPX_OK);
    assert_eq!(unsafe { qpx_install_snapshot(h, 0, 0, cs.as_ptr(), cs.len()) }, QPX_ERR_NOT_DRAINED);
    unsafe { drain(&[h], 0, &mut net, &mut commits) };

    unsafe { qpx_replica_free(h) };
}
