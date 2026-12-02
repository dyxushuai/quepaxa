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

/// `qpx_replica_new` from `cfg` with no durable records, then frees `cfg`.
fn replica_from(cfg: *mut qpx_config, records: &[qpx_bytes]) -> (i32, *mut qpx_replica) {
    let mut h = ptr::null_mut();
    let rc = unsafe { qpx_replica_new(cfg, records.as_ptr(), records.len(), 0, &mut h) };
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
    qpx_action { kind: 0, flags: 0, id: 0, slot: 0, peer: 0, bytes: empty_bytes(), count: 0, then_count: 0 }
}

fn copy(b: qpx_bytes) -> Vec<u8> {
    if b.len == 0 {
        return Vec::new();
    }
    // SAFETY: the library returned a valid borrowed range, used before the next call.
    unsafe { std::slice::from_raw_parts(b.ptr, b.len) }.to_vec()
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
            QPX_ACTION_SEND => net.push((a.peer, copy(a.bytes))),
            QPX_ACTION_PERSIST => {
                for k in 0..a.then_count {
                    let (mut to, mut b) = (0, empty_bytes());
                    assert_eq!(unsafe { qpx_action_then(r[i], k, &mut to, &mut b) }, QPX_OK);
                    net.push((to, copy(b)));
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
    let mut b = empty_bytes();
    assert_eq!(unsafe { qpx_action_record(h, 0, &mut b) }, QPX_ERR_INVALID_ARGUMENT);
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
    assert_eq!(unsafe { qpx_replica_new(cfg, ptr::null(), 0, 0, &mut h) }, QPX_OK);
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

    assert_eq!(unsafe { qpx_replica_new(cfg, ptr::null(), 0, 0, &mut h) }, QPX_OK);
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
fn abi_version_reflects_v0_13_additions() {
    assert_eq!(QPX_ABI_VERSION_MAJOR, 0);
    assert_eq!(QPX_ABI_VERSION_MINOR, 13);
    assert_eq!(qpx_abi_version(), 13);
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
    assert_eq!(unsafe { qpx_set_in_flight_slots(h, 0) }, QPX_ERR_INVALID_CONFIG);
    assert_eq!(unsafe { qpx_set_in_flight_slots(h, 9) }, QPX_ERR_INVALID_CONFIG);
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
                    net.push((act.peer, copy(act.bytes)));
                }
                QPX_ACTION_PERSIST => {
                    for k in 0..act.then_count {
                        let (mut to, mut b) = (0, empty_bytes());
                        assert_eq!(unsafe { qpx_action_then(h, k, &mut to, &mut b) }, QPX_OK);
                        assert_eq!(unsafe { qpx_action_then_class(h, k, &mut cls) }, QPX_OK);
                        assert!(valid_classes.contains(&cls), "unexpected then class {cls}");
                        *saw_then = true;
                        net.push((to, copy(b)));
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
