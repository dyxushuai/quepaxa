//! P1 regression tests for FFI-M1: `qpx_fence` and `qpx_storage_failed` succeed mid-drain
//! while `Send`, `Persist`, and causal reports sit unpolled in `h.queue`.
#![expect(clippy::undocumented_unsafe_blocks, reason = "integration test exercises the raw C ABI directly")]

use std::ptr;

use quepaxa_ffi::*;

const MEMBERS: [u32; 3] = [0, 1, 2];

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
    unsafe { std::slice::from_raw_parts(b.ptr, b.len) }.to_vec()
}

fn copy_frame(head: qpx_bytes, tail: qpx_bytes) -> Vec<u8> {
    let mut out = Vec::with_capacity(head.len + tail.len);
    out.extend_from_slice(&copy(head));
    out.extend_from_slice(&copy(tail));
    out
}

fn bootstrap_cluster() -> [*mut qpx_replica; 3] {
    let mut out = [ptr::null_mut(); 3];
    for id in 0..3u32 {
        let mut cfg = ptr::null_mut();
        let seed = [id as u8 + 41; 32];
        assert_eq!(
            unsafe {
                qpx_config_new(
                    b"p1-fence-tests!!".as_ptr(),
                    id,
                    MEMBERS.as_ptr(),
                    MEMBERS.len(),
                    seed.as_ptr(),
                    &mut cfg,
                )
            },
            QPX_OK
        );
        assert_eq!(unsafe { qpx_replica_bootstrap(cfg, 0, &mut out[id as usize]) }, QPX_OK);
        unsafe { qpx_config_free(cfg) };
    }
    out
}

fn drain_persist_and_sends(h: *mut qpx_replica, now_ns: u64, net: &mut Vec<(u32, Vec<u8>)>) {
    let mut a = empty_action();
    let mut pid = None;
    loop {
        let rc = unsafe { qpx_poll(h, &mut a) };
        if rc == QPX_EMPTY {
            break;
        }
        assert_eq!(rc, QPX_OK);
        match a.kind {
            QPX_ACTION_SEND => net.push((a.peer, copy_frame(a.head, a.tail))),
            QPX_ACTION_PERSIST => {
                for k in 0..a.then_count {
                    let (mut to, mut head, mut tail) = (0, empty_bytes(), empty_bytes());
                    assert_eq!(unsafe { qpx_action_then(h, k, &mut to, &mut head, &mut tail) }, QPX_OK);
                    net.push((to, copy_frame(head, tail)));
                }
                pid = Some(a.id);
            }
            _ => {}
        }
    }
    if let Some(id) = pid {
        assert_eq!(unsafe { qpx_persisted(h, now_ns, id) }, QPX_OK);
        drain_persist_and_sends(h, now_ns, net);
    }
}

struct MidDrainSetup {
    replicas: [*mut qpx_replica; 3],
    p1: u64,
    p2: u64,
    rb1: u64,
    rb2: u64,
}

/// Leaves `replicas[0]` with unpolled `Send`, `Persist`, `Commit`, `Committed`, and `ReadReady`
/// actions buffered inside `h.queue`, plus in-flight `p2` and `rb2`.
fn setup_mid_drain_queue() -> MidDrainSetup {
    let replicas = bootstrap_cluster();
    let mut net = Vec::new();
    for &h in &replicas {
        drain_persist_and_sends(h, 0, &mut net);
    }
    net.clear();

    // Leader 0 proposes `p1` (slot 0); follower 1 persists and prepares `RecordReply` to 0.
    let mut p1 = 0;
    assert_eq!(unsafe { qpx_propose(replicas[0], 1, b"slot0".as_ptr(), 5, &mut p1) }, QPX_OK);
    drain_persist_and_sends(replicas[0], 1, &mut net);

    let mut reply_for_p1 = None;
    for (to, msg) in net.drain(..) {
        if to == 1 {
            assert_eq!(unsafe { qpx_handle_message(replicas[1], 1, msg.as_ptr(), msg.len()) }, QPX_OK);
            let mut fnet = Vec::new();
            drain_persist_and_sends(replicas[1], 1, &mut fnet);
            for (fto, fmsg) in fnet {
                if fto == 0 {
                    reply_for_p1 = Some(fmsg);
                }
            }
        }
    }
    let reply_for_p1 = reply_for_p1.expect("follower 1 should reply for p1");

    // Start `rb1`, collect `ReadReply` from follower 1 (with `high = 1`), and feed it to 0.
    let mut rb1 = 0;
    assert_eq!(unsafe { qpx_read_barrier(replicas[0], 2, &mut rb1) }, QPX_OK);
    drain_persist_and_sends(replicas[0], 2, &mut net);

    let mut read_reply = None;
    for (to, msg) in net.drain(..) {
        if to == 1 {
            assert_eq!(unsafe { qpx_handle_message(replicas[1], 2, msg.as_ptr(), msg.len()) }, QPX_OK);
            let mut fnet = Vec::new();
            drain_persist_and_sends(replicas[1], 2, &mut fnet);
            for (fto, fmsg) in fnet {
                if fto == 0 {
                    read_reply = Some(fmsg);
                }
            }
        }
    }
    let read_reply = read_reply.expect("follower 1 should reply to ReadQuery");
    assert_eq!(unsafe { qpx_handle_message(replicas[0], 3, read_reply.as_ptr(), read_reply.len()) }, QPX_OK);
    drain_persist_and_sends(replicas[0], 3, &mut net);
    net.clear();

    // Queue `rb2` (waits behind `rb1`) and propose `p2` (stays in-flight across fence).
    let mut rb2 = 0;
    assert_eq!(unsafe { qpx_read_barrier(replicas[0], 4, &mut rb2) }, QPX_OK);
    drain_persist_and_sends(replicas[0], 4, &mut net);
    let mut p2 = 0;
    assert_eq!(unsafe { qpx_propose(replicas[0], 4, b"inflight".as_ptr(), 8, &mut p2) }, QPX_OK);
    drain_persist_and_sends(replicas[0], 4, &mut net);
    net.clear();

    // Deliver `RecordReply` for `p1`: commits slot 0 (`Commit` + `Committed`), resolves `rb1`
    // (`ReadReady`), starts `rb2` (`Send`), and emits decision `Persist` — all unpolled!
    assert_eq!(
        unsafe { qpx_handle_message(replicas[0], 5, reply_for_p1.as_ptr(), reply_for_p1.len()) },
        QPX_OK
    );

    MidDrainSetup { replicas, p1, p2, rb1, rb2 }
}

fn free_all(replicas: [*mut qpx_replica; 3]) {
    for h in replicas {
        unsafe { qpx_replica_free(h) };
    }
}

fn verify_mid_drain_fence(poll_one_first: bool, use_storage_failed: bool) {
    let setup = setup_mid_drain_queue();
    let h = setup.replicas[0];

    // Before fencing, `h` is genuinely undrained (non-fence mutating calls reject with NOT_DRAINED).
    let mut out_len = 0;
    assert_eq!(unsafe { qpx_core_state(h, ptr::null_mut(), 0, &mut out_len) }, QPX_ERR_NOT_DRAINED);

    let mut pre_polled_commit = false;
    if poll_one_first {
        let mut first = empty_action();
        assert_eq!(unsafe { qpx_poll(h, &mut first) }, QPX_OK);
        if first.kind == QPX_ACTION_COMMIT {
            pre_polled_commit = true;
        }
        // Still undrained (`h.current` is Some and more actions remain in `h.queue`).
        assert_eq!(unsafe { qpx_core_state(h, ptr::null_mut(), 0, &mut out_len) }, QPX_ERR_NOT_DRAINED);
    }

    if use_storage_failed {
        assert_eq!(unsafe { qpx_storage_failed(h, 10) }, QPX_OK);
    } else {
        assert_eq!(unsafe { qpx_fence(h) }, QPX_OK);
    }

    let mut kinds = Vec::new();
    let mut saw_commit = pre_polled_commit;
    let mut saw_committed_p1 = false;
    let mut saw_read_ready_rb1 = false;
    let mut dropped_ids = Vec::new();

    let mut a = empty_action();
    loop {
        let rc = unsafe { qpx_poll(h, &mut a) };
        if rc == QPX_EMPTY {
            break;
        }
        assert_eq!(rc, QPX_OK);
        kinds.push(a.kind);
        assert_ne!(a.kind, QPX_ACTION_SEND, "unpolled Send must be discarded on fence");
        assert_ne!(a.kind, QPX_ACTION_PERSIST, "unpolled Persist must be discarded on fence");
        match a.kind {
            QPX_ACTION_COMMIT if a.slot == 0 => saw_commit = true,
            QPX_ACTION_COMMITTED if a.id == setup.p1 && a.slot == 0 => saw_committed_p1 = true,
            QPX_ACTION_READ_READY if a.id == setup.rb1 && a.slot == 0 => saw_read_ready_rb1 = true,
            QPX_ACTION_DROPPED => {
                assert_eq!(a.flags, QPX_DROP_FENCED);
                dropped_ids.push(a.id);
            }
            _ => {}
        }
    }

    assert!(saw_commit, "causal Commit must be preserved across fence (kinds={kinds:?})");
    assert!(saw_committed_p1, "causal Committed for p1 must be preserved (kinds={kinds:?})");
    assert!(saw_read_ready_rb1, "causal ReadReady for rb1 must be preserved (kinds={kinds:?})");
    assert!(dropped_ids.contains(&setup.p2), "in-flight proposal p2 must be Dropped(Fenced)");
    assert!(dropped_ids.contains(&setup.rb2), "in-flight read rb2 must be Dropped(Fenced)");

    // Drained cleanly; replica is fenced and idempotent re-fence / storage_failed still succeed.
    let mut next_p = 0;
    assert_eq!(unsafe { qpx_propose(h, 11, b"after".as_ptr(), 5, &mut next_p) }, QPX_ERR_FENCED);
    assert_eq!(unsafe { qpx_fence(h) }, QPX_OK);
    assert_eq!(unsafe { qpx_storage_failed(h, 12) }, QPX_OK);
    assert_eq!(unsafe { qpx_poll(h, &mut a) }, QPX_EMPTY);

    free_all(setup.replicas);
}

#[test]
fn qpx_fence_succeeds_mid_drain_discards_send_persist_and_preserves_causal_reports() {
    // Also sanity check that the setup itself really places Send + Persist + Commit +
    // Committed + ReadReady into `h.queue` before fencing.
    let setup = setup_mid_drain_queue();
    let h = setup.replicas[0];
    let mut saw_send = false;
    let mut saw_persist = false;
    let mut saw_commit = false;
    let mut saw_committed = false;
    let mut saw_read_ready = false;
    let mut a = empty_action();
    while unsafe { qpx_poll(h, &mut a) } == QPX_OK {
        match a.kind {
            QPX_ACTION_SEND => saw_send = true,
            QPX_ACTION_PERSIST => saw_persist = true,
            QPX_ACTION_COMMIT => saw_commit = true,
            QPX_ACTION_COMMITTED => saw_committed = true,
            QPX_ACTION_READ_READY => saw_read_ready = true,
            _ => {}
        }
    }
    assert!(
        saw_send && saw_persist && saw_commit && saw_committed && saw_read_ready,
        "setup must populate all 5 action kinds (send={saw_send}, persist={saw_persist}, commit={saw_commit}, committed={saw_committed}, read_ready={saw_read_ready})"
    );
    free_all(setup.replicas);

    verify_mid_drain_fence(false, false);
    verify_mid_drain_fence(true, false);
}

#[test]
fn qpx_storage_failed_succeeds_mid_drain_discards_send_persist_and_preserves_causal_reports() {
    verify_mid_drain_fence(false, true);
    verify_mid_drain_fence(true, true);
}
