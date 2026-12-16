use super::*;
use crate::ops::{self, Request};

/// A single-member node whose persists are reported by hand (no writer thread).
fn node(name: &str) -> Node {
    let dir = std::env::temp_dir().join(format!("kv-tokio-node-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let (disk, _records) = Disk::open(&dir).unwrap();
    let cfg = quepaxa::Config::new([1; 16], quepaxa::NodeId(0), vec![quepaxa::NodeId(0)], [2; 32]);
    let replica = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let (events, _) = tmpsc::channel(16);
    let mut n = Node::new(replica, disk, Peers::default(), u64::MAX, events);
    n.drain();
    n
}

#[test]
fn every_report_reaches_the_replica_even_when_several_arrive_together() {
    let mut n = node("reports");
    let (reply, _) = oneshot::channel();
    n.on_client(
        n.now(),
        Cmd::Write(Request::Put { key: b"k".to_vec(), value: b"v".to_vec(), prev_kv: false }),
        reply,
    );
    n.drain();
    let id = n.persist.last_pending_id().expect("the proposal persists");
    // Two reports taken in one turn: the first produces actions, the second is a failure.
    n.persist.push_test_report(id, true);
    n.persist.push_test_report(id, false);
    n.on_written();
    assert!(n.persist.is_fenced());
    assert_eq!(
        n.replica.propose(n.now(), Bytes::from_static(b"x")),
        Err(quepaxa::Error::Fenced),
        "the storage failure fenced the replica"
    );
}

/// Acknowledges every persist issued so far, as the writer thread would.
fn settle(n: &mut Node) {
    while n.persist.settle_manual_next() {
        n.on_written();
    }
}

#[test]
fn each_write_gets_the_result_it_saw_in_log_order() {
    let mut n = node("results");
    let put = |n: &mut Node, v: &[u8]| {
        let (reply, rx) = oneshot::channel();
        let req = Request::Put { key: b"k".to_vec(), value: v.to_vec(), prev_kv: true };
        n.on_client(n.now(), Cmd::Write(req), reply);
        n.drain();
        rx
    };
    let mut first = put(&mut n, b"1");
    settle(&mut n);
    assert!(first.try_recv().is_err(), "answered before it was applied");
    n.apply_now();
    let mut second = put(&mut n, b"2");
    settle(&mut n);
    n.apply_now();
    let Ok(Reply::Done(a)) = first.try_recv() else { panic!("first write unanswered") };
    let Ok(Reply::Done(b)) = second.try_recv() else { panic!("second write unanswered") };
    assert_eq!(a.revision, 1);
    let ops::Response::Put { prev: Some(prev) } = b.response else { panic!("{b:?}") };
    assert_eq!((b.revision, &*prev.value), (2, &b"1"[..]));
}

/// A line-protocol request on `n`, taken in the current turn.
fn ask(n: &mut Node, cmd: Cmd) -> oneshot::Receiver<Reply> {
    let (reply, rx) = oneshot::channel();
    n.on_client(n.now(), cmd, reply);
    n.drain();
    rx
}

fn value(reply: Result<Reply, oneshot::error::TryRecvError>) -> Option<Vec<u8>> {
    let Ok(Reply::Done(ops::Applied { response: ops::Response::Range { kvs, .. }, .. })) = reply else {
        panic!("not a read result: {reply:?}")
    };
    kvs.first().map(|(_, e)| e.value.to_vec())
}

#[test]
fn a_linearizable_read_sees_every_write_decided_before_it() {
    let mut n = node("read-after-commit");
    let put = Request::Put { key: b"k".to_vec(), value: b"v".to_vec(), prev_kv: false };
    let mut write = ask(&mut n, Cmd::Write(put));
    // The write commits; the apply thread has not been handed it yet.
    settle(&mut n);
    let mut read = ask(&mut n, Cmd::Read { range: RangeReq::key(b"k"), linearizable: true });
    let mut stale = ask(&mut n, Cmd::Read { range: RangeReq::key(b"k"), linearizable: false });
    settle(&mut n);
    assert!(read.try_recv().is_err() && stale.try_recv().is_err(), "answered before the apply thread ran");
    n.apply_now();
    assert!(matches!(write.try_recv(), Ok(Reply::Done(_))));
    assert_eq!(value(read.try_recv()), Some(b"v".to_vec()), "the read missed a write decided before it");
    assert_eq!(
        value(stale.try_recv()),
        Some(b"v".to_vec()),
        "a stale read sees what was handed over before it"
    );
}

#[test]
fn a_snapshot_is_taken_at_the_slot_the_event_loop_names() {
    let mut n = node("snapshot-cut");
    let (events, mut saved) = tmpsc::channel(4);
    let ApplyState::Manual(applier, _) = &mut n.applier else { panic!("manual applier") };
    **applier =
        Applier::new(n.replica.id(), n.replica.incarnation(), n.snapshots.writer().clone(), move |s| {
            let _ = events.blocking_send(Ev::SnapshotSaved {
                through: s.through,
                core: s.core,
                bytes: s.bytes,
                saved: s.saved,
            });
        });
    n.snapshots.set_every(1);
    let put = |v: &[u8]| Cmd::Write(Request::Put { key: b"k".to_vec(), value: v.to_vec(), prev_kv: false });
    let _first = ask(&mut n, put(b"1"));
    settle(&mut n);
    n.maybe_snapshot();
    let through = n.applied - 1;
    // A later write handed over in the same batch is not in the snapshot.
    let _second = ask(&mut n, put(b"2"));
    settle(&mut n);
    n.apply_now();
    let Some(Ev::SnapshotSaved { through: t, bytes, saved: Ok(true), core }) = saved.blocking_recv() else {
        panic!("the snapshot was not saved")
    };
    assert_eq!(t, through);
    let snap = decode_snapshot(&bytes).unwrap();
    assert_eq!((snap.through, &*snap.kv.get(b"k").unwrap().value), (through, &b"1"[..]));
    let ApplyState::Manual(applier, _) = &n.applier else { panic!("manual applier") };
    assert_eq!(applier.kv().get(b"k").unwrap().value[..], b"2"[..]);
    // The log is compacted through the snapshot only once it is saved.
    n.on_event(Ev::SnapshotSaved { through: t, core, bytes, saved: Ok(true) });
    assert_eq!(n.snapshots.own_through(), Some(through));
}

#[test]
fn writes_past_the_admission_bound_are_refused_busy_until_earlier_ones_commit() {
    let mut n = node("admission");
    let req = |v: &[u8]| Request::Put { key: b"k".to_vec(), value: v.to_vec(), prev_kv: false };
    let one = req(b"1").encode().len() as u64;
    n.admit_up_to(one);
    let _first = ask(&mut n, Cmd::Write(req(b"1")));
    let mut refused = ask(&mut n, Cmd::Write(req(b"2")));
    assert!(
        matches!(refused.try_recv(), Ok(Reply::Failed(Failure::Refused(quepaxa::Error::Busy)))),
        "the second write would pass the bound"
    );
    assert_eq!(n.admitted_bytes, one);
    // The first commits: room again.
    settle(&mut n);
    assert_eq!(n.admitted_bytes, 0, "a committed write leaves the bound");
    let mut again = ask(&mut n, Cmd::Write(req(b"3")));
    assert!(again.try_recv().is_err(), "admitted, waiting for its commit");
}

#[test]
fn the_admission_bound_is_independent_of_in_flight_slots() {
    let default_cfg = quepaxa::Config::new([1; 16], quepaxa::NodeId(0), vec![quepaxa::NodeId(0)], [2; 32]);
    let expected = 16 * u64::from(default_cfg.max_batch_bytes);
    assert_eq!(admission_bytes(&default_cfg), expected);

    let mut narrow = default_cfg;
    narrow.max_in_flight_slots = 1;
    assert_eq!(admission_bytes(&narrow), expected, "lowering static W must not shrink admission");
}

#[test]
fn lowering_in_flight_slots_at_runtime_does_not_shed_admitted_writes() {
    let dir = std::env::temp_dir().join(format!("kv-tokio-node-lower-w-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let (disk, _records) = Disk::open(&dir).unwrap();
    let mut cfg = quepaxa::Config::new([1; 16], quepaxa::NodeId(0), vec![quepaxa::NodeId(0)], [2; 32]);
    cfg.max_batch_bytes = 1024;
    cfg.max_in_flight_slots = 8;
    let admit = admission_bytes(&cfg);
    assert_eq!(admit, 16 * 1024);
    let replica = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let (events, _) = tmpsc::channel(16);
    let mut n = Node::new(replica, disk, Peers::default(), u64::MAX, events);
    n.admit_up_to(admit);
    n.drain();

    // Lower W from 8 to 1 at runtime: admitted bytes stay under the independent 16 KiB bound
    // even past the old W=1 bound (2 * 1024 = 2048 bytes), with zero Busy refusals.
    n.replica.set_in_flight_slots(1).unwrap();
    assert_eq!(n.replica.in_flight_slots(), 1);
    let mut replies = Vec::new();
    for i in 0..5u8 {
        let req = Request::Put { key: vec![i], value: vec![b'x'; 600], prev_kv: false };
        let mut rx = ask(&mut n, Cmd::Write(req));
        assert!(
            rx.try_recv().is_err(),
            "write {i} must be admitted without Busy shedding after lowering W to 1"
        );
        replies.push(rx);
    }
    assert!(n.admitted_bytes > 2 * 1024, "admitted bytes exceed old W=1 bound without shedding");
    settle(&mut n);
    n.apply_now();
    assert_eq!(n.admitted_bytes, 0);
    for (i, mut rx) in replies.into_iter().enumerate() {
        assert!(matches!(rx.try_recv(), Ok(Reply::Done(_))), "write {i} committed cleanly");
    }
}
