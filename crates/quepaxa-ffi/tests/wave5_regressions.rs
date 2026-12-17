//! Wave 5 regression tests covering C ABI 2.0, drained-queue guards on `qpx_emitted_index` /
//! `qpx_core_state`, and `Error::OutOfRange -> QPX_ERR_INVALID_ARGUMENT`.
#![expect(clippy::undocumented_unsafe_blocks, reason = "integration test exercises the raw C ABI directly")]

use std::ptr;

use quepaxa_ffi::*;

fn bootstrap_singleton() -> *mut qpx_replica {
    let mut cfg = ptr::null_mut();
    let members = [0u32];
    let seed = [7u8; 32];
    assert_eq!(
        unsafe {
            qpx_config_new(
                b"wave5-abi-tests!".as_ptr(),
                0,
                members.as_ptr(),
                members.len(),
                seed.as_ptr(),
                &mut cfg,
            )
        },
        QPX_OK
    );
    let mut h = ptr::null_mut();
    assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, &mut h) }, QPX_OK);
    unsafe { qpx_config_free(cfg) };
    h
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

#[test]
fn p0_1_abi_version_is_2_0() {
    assert_eq!(QPX_ABI_VERSION_MAJOR, 2);
    assert_eq!(QPX_ABI_VERSION_MINOR, 0);
    assert_eq!(qpx_abi_version(), 0x0002_0000);
}

#[test]
fn p1_2_emitted_index_and_core_state_require_drained_actions() {
    let h = bootstrap_singleton();
    let mut emitted = u64::MAX;
    let mut cs_len = usize::MAX;

    // Immediately after bootstrap, initial Persist(Genesis) is buffered in `h.queue`.
    assert_eq!(unsafe { qpx_emitted_index(h, &mut emitted) }, QPX_ERR_NOT_DRAINED);
    assert_eq!(unsafe { qpx_core_state(h, ptr::null_mut(), 0, &mut cs_len) }, QPX_ERR_NOT_DRAINED);

    // Drain bootstrap actions and persist id 0.
    let mut a = empty_action();
    let mut persist_id = None;
    loop {
        let rc = unsafe { qpx_poll(h, &mut a) };
        if rc == QPX_EMPTY {
            break;
        }
        assert_eq!(rc, QPX_OK);
        if a.kind == QPX_ACTION_PERSIST {
            persist_id = Some(a.id);
        }
    }
    assert_eq!(unsafe { qpx_persisted(h, 1, persist_id.unwrap()) }, QPX_OK);
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {}

    // Propose a value and persist it: the resulting `QPX_ACTION_COMMIT` is buffered in `h.queue`.
    let mut prop_id = 0u64;
    let payload = b"hello-wave5";
    assert_eq!(unsafe { qpx_propose(h, 2, payload.as_ptr(), payload.len(), &mut prop_id) }, QPX_OK);
    let mut pid = None;
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {
        if a.kind == QPX_ACTION_PERSIST {
            pid = Some(a.id);
        }
    }
    assert_eq!(unsafe { qpx_persisted(h, 3, pid.unwrap()) }, QPX_OK);

    // Before the caller has polled `QPX_ACTION_COMMIT` out of `h.queue`, BOTH `qpx_emitted_index`
    // and `qpx_core_state` MUST refuse with `QPX_ERR_NOT_DRAINED`!
    assert_eq!(unsafe { qpx_emitted_index(h, &mut emitted) }, QPX_ERR_NOT_DRAINED);
    assert_eq!(unsafe { qpx_core_state(h, ptr::null_mut(), 0, &mut cs_len) }, QPX_ERR_NOT_DRAINED);

    // Drain until QPX_EMPTY (caller observes Commit for slot 0).
    let mut saw_commit = false;
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {
        if a.kind == QPX_ACTION_COMMIT {
            saw_commit = true;
        }
    }
    assert!(saw_commit);

    // Now that the queue is drained, both `qpx_emitted_index` and `qpx_core_state` succeed cleanly!
    assert_eq!(unsafe { qpx_emitted_index(h, &mut emitted) }, QPX_OK);
    assert_eq!(emitted, 1);
    assert_eq!(unsafe { qpx_core_state(h, ptr::null_mut(), 0, &mut cs_len) }, QPX_BUFFER_TOO_SMALL);
    let mut buf = vec![0u8; cs_len];
    assert_eq!(unsafe { qpx_core_state(h, buf.as_mut_ptr(), buf.len(), &mut cs_len) }, QPX_OK);

    unsafe { qpx_replica_free(h) };
}

#[test]
fn p3_9_out_of_range_maps_to_invalid_argument() {
    let h = bootstrap_singleton();
    let mut a = empty_action();
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {}

    assert_eq!(unsafe { qpx_set_in_flight_slots(h, 0) }, QPX_ERR_INVALID_ARGUMENT);
    assert_eq!(unsafe { qpx_set_in_flight_slots(h, 99) }, QPX_ERR_INVALID_ARGUMENT);

    unsafe { qpx_replica_free(h) };
}
