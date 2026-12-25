use super::*;
use crate::kv::{Entry, Kv};
use crate::ops::{Request, Response};
use crate::peer_io::PeerLink;
use crate::storage::encode_snapshot;
use quepaxa::{Config, NodeId};

fn temp_dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("kv-tokio-p0-install-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn cluster_cfg(id: u32, seed: [u8; 32]) -> Config {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut cfg = Config::new([7; 16], NodeId(id), members, seed);
    cfg.leader_order = vec![NodeId(1), NodeId(2), NodeId(0)];
    cfg.max_in_flight_slots = 4;
    cfg
}

fn make_cluster_snapshot(through: u64) -> Bytes {
    let mut r1 = Replica::bootstrap(cluster_cfg(1, [9; 32]), Timestamp(0)).unwrap();
    let mut r2 = Replica::bootstrap(cluster_cfg(2, [10; 32]), Timestamp(0)).unwrap();

    // Drive `r1` and `r2` to commit slots `0..=through` (`r0` stays behind at 0).
    let mut inboxes: [Vec<Bytes>; 3] = Default::default();
    let pump_replica = |r: &mut Replica, inboxes: &mut [Vec<Bytes>; 3]| {
        let mut actions = Vec::new();
        r.poll_actions(&mut actions);
        while !actions.is_empty() {
            let mut persist_ids = Vec::new();
            for a in actions.drain(..) {
                match a {
                    Action::Send(o) => inboxes[o.to.0 as usize].push(o.frame.to_bytes()),
                    Action::Persist { id, then, .. } => persist_ids.push((id, then)),
                    _ => {}
                }
            }
            for (pid, then) in persist_ids {
                for o in then {
                    inboxes[o.to.0 as usize].push(o.frame.to_bytes());
                }
                let _ = r.handle(Timestamp(0), Input::Persisted(pid));
                r.poll_actions(&mut actions);
            }
        }
    };

    pump_replica(&mut r1, &mut inboxes);
    pump_replica(&mut r2, &mut inboxes);

    for slot_idx in 0..=through {
        let payload = Bytes::from(
            Request::Put { key: format!("k{slot_idx}").into_bytes(), value: b"val".to_vec(), prev_kv: false }
                .encode(),
        );
        let _ = r1.propose(Timestamp(slot_idx + 1), payload).unwrap();
        pump_replica(&mut r1, &mut inboxes);
        for _ in 0..20 {
            if r1.emitted_index() > slot_idx {
                break;
            }
            for msg in std::mem::take(&mut inboxes[2]) {
                let _ = r2.handle(Timestamp(slot_idx + 1), Input::Message(msg));
                pump_replica(&mut r2, &mut inboxes);
            }
            for msg in std::mem::take(&mut inboxes[1]) {
                let _ = r1.handle(Timestamp(slot_idx + 1), Input::Message(msg));
                pump_replica(&mut r1, &mut inboxes);
            }
        }
    }
    assert!(r1.emitted_index() > through);
    let core = r1.core_state();
    let kv = Kv::restore(
        through + 1,
        [(
            b"snap-key".to_vec(),
            Entry { value: b"snap-val".as_slice().into(), create: 1, modified: 1, version: 1 },
        )],
    );
    Bytes::from(encode_snapshot(through, &core, &kv))
}

fn lagging_node(name: &str) -> (Node, tmpsc::Receiver<Ev>, tmpsc::Receiver<PeerFrame>, std::path::PathBuf) {
    let dir = temp_dir(name);
    let (disk, _) = Disk::open(&dir).unwrap();
    let cfg = cluster_cfg(0, [8; 32]);
    let replica = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let (tx1, rx1) = tmpsc::channel(32);
    let mut peers = Peers::default();
    peers.insert(1, PeerLink::new(tx1.clone(), tx1.clone(), tx1, tmpsc::channel(4).0));
    let (events, ev_rx) = tmpsc::channel(16);
    let mut n = Node::new(replica, disk, peers, u64::MAX, events);
    n.drain();
    while n.persist.settle_manual_next() {
        n.on_written();
    }
    // Pretend the replica already requested a snapshot from peer 1.
    assert!(n.snapshots.should_request(1, Instant::now()));
    (n, ev_rx, rx1, dir)
}

#[test]
fn peer_snapshot_save_failure_fences_without_applying_or_leaking_sends() {
    let snap_bytes = make_cluster_snapshot(2);
    let (mut n, mut ev_rx, mut peer1_rx, dir) = lagging_node("save-fail");

    // Block `write_file_atomic(..., "snapshot.tmp", ...)` on disk so background save fails.
    std::fs::create_dir(dir.join("snapshot.tmp")).unwrap();

    n.on_event(Ev::Peer { from: 1, frame: PeerFrame::Snapshot(snap_bytes.clone()) });

    // Before Ev::PeerSnapshotSaved returns, nothing is mutated, applied, or sent.
    assert!(n.snapshots.is_peer_saving());
    assert_eq!(n.replica.emitted_index(), 0);
    assert_eq!(n.applied, 0);
    assert!(n.to_apply.is_empty());
    assert!(peer1_rx.try_recv().is_err(), "no ungated peer sends before snapshot save completes");

    // A second snapshot arrival while save is in flight is deduplicated.
    n.on_event(Ev::Peer { from: 1, frame: PeerFrame::Snapshot(snap_bytes) });

    let ev = ev_rx.blocking_recv().expect("PeerSnapshotSaved event");
    assert!(matches!(ev, Ev::PeerSnapshotSaved { saved: Err(_), .. }));
    n.on_event(ev);

    assert!(!n.snapshots.is_peer_saving());
    assert!(n.replica.is_fenced(), "disk snapshot save failure must fence replica");
    assert!(n.persist.is_fenced(), "disk snapshot save failure must fence persister");
    assert_eq!(n.replica.emitted_index(), 0);
    assert_eq!(n.applied, 0);
    assert!(n.to_apply.is_empty(), "Job::Install must never be pushed on save failure");
    assert!(peer1_rx.try_recv().is_err(), "no ungated sends leaked on save failure");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn peer_snapshot_save_success_installs_after_persistence_and_stale_is_noop() {
    let snap_bytes = make_cluster_snapshot(2);
    let (mut n, mut ev_rx, _peer1_rx, dir) = lagging_node("save-ok");

    n.on_event(Ev::Peer { from: 1, frame: PeerFrame::Snapshot(snap_bytes.clone()) });
    assert_eq!(n.replica.emitted_index(), 0);
    assert!(n.to_apply.is_empty());

    let ev = ev_rx.blocking_recv().expect("PeerSnapshotSaved event");
    assert!(matches!(ev, Ev::PeerSnapshotSaved { saved: Ok(true), through: 2, .. }));
    n.on_event(ev);

    assert!(!n.snapshots.is_peer_saving());
    assert!(!n.replica.is_fenced());
    assert_eq!(n.replica.emitted_index(), 3);
    assert_eq!(n.applied, 3);
    assert_eq!(n.snapshots.own_through(), Some(2));
    assert!(n.to_apply.iter().any(|j| matches!(j, Job::Install(_))));
    n.apply_now();

    let (reply, mut rx) = oneshot::channel();
    n.on_client(n.now(), Cmd::Read { range: RangeReq::key(b"snap-key"), linearizable: false }, reply);
    n.apply_now();
    let Ok(Reply::Done(applied)) = rx.try_recv() else { panic!("snapshot read failed") };
    assert!(matches!(
        applied.response,
        Response::Range { ref kvs, .. } if kvs.len() == 1 && kvs[0].1.value.as_ref() == b"snap-val"
    ));

    // Sending an older snapshot now is ignored by can_install_snapshot without spawning.
    let older_bytes = make_cluster_snapshot(1);
    assert!(n.snapshots.should_request(1, Instant::now() + Duration::from_secs(5)));
    n.on_event(Ev::Peer { from: 1, frame: PeerFrame::Snapshot(older_bytes) });
    assert!(!n.snapshots.is_peer_saving());
    assert!(ev_rx.try_recv().is_err());

    // Direct Ok(false) PeerSnapshotSaved event (newer snapshot won race) is a clean no-op.
    n.on_event(Ev::PeerSnapshotSaved {
        through: 2,
        core: Bytes::new(),
        kv: Kv::default(),
        bytes: snap_bytes,
        saved: Ok(false),
    });
    assert!(!n.replica.is_fenced());
    assert_eq!(n.applied, 3);

    let _ = std::fs::remove_dir_all(&dir);
}
