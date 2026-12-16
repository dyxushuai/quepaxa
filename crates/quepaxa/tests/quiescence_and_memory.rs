//! Black-box acceptance tests for native quiescence (`Replica::is_idle`), shared peer RTT
//! injection (`Replica::note_peer_rtt` / `Config::probe_peer_rtt`), and cold-state memory bounds.

mod common;

use std::collections::BTreeMap;

use bytes::Bytes;
use common::{T0, drain};
use core::time::Duration;
use quepaxa::{
    Action, Config, DropReason, Frame, Input, NodeId, Outbound, OutboundClass, PlacementConfig, Replica,
    RttSource, Slot, Timestamp,
};

const MS: u64 = 1_000_000;
const SEC: u64 = 1_000 * MS;

fn mk_cfg(cluster_id: [u8; 16], id: u32, members: &[u32]) -> Config {
    Config::new(cluster_id, NodeId(id), members.iter().copied().map(NodeId).collect(), [id as u8 + 11; 32])
}

/// Drives a set of replicas (not necessarily contiguous IDs) until all in-flight messages and
/// persists settle, returning all other emitted `(replica_idx, Action)` pairs.
fn drive_cluster(rs: &mut [Replica], disks: &mut [Vec<Bytes>], now: Timestamp) -> Vec<(usize, Action)> {
    let idx_of: BTreeMap<NodeId, usize> = rs.iter().enumerate().map(|(i, r)| (r.id(), i)).collect();
    let mut queue = std::collections::VecDeque::<(usize, Input)>::new();
    let mut observed = Vec::new();
    let mut steps = 0usize;

    loop {
        for (i, r) in rs.iter_mut().enumerate() {
            for a in drain(r) {
                match a {
                    Action::Persist { id, records, then, mode } => {
                        if mode.is_replace() {
                            disks[i].clear();
                        }
                        disks[i].extend(records.into_iter().map(Frame::into_bytes));
                        for o in then {
                            if let Some(&dst) = idx_of.get(&o.to) {
                                queue.push_back((dst, Input::Message(o.frame.into_bytes())));
                            }
                        }
                        queue.push_back((i, Input::Persisted(id)));
                    }
                    Action::Send(o) => {
                        if let Some(&dst) = idx_of.get(&o.to) {
                            queue.push_back((dst, Input::Message(o.frame.into_bytes())));
                        }
                    }
                    other => observed.push((i, other)),
                }
            }
        }
        let Some((dst, input)) = queue.pop_front() else {
            return observed;
        };
        steps += 1;
        assert!(steps < 100_000, "cluster failed to converge");
        rs[dst].handle(now, input).unwrap();
    }
}

fn ack_all_persists(r: &mut Replica, disk: &mut Vec<Bytes>, now: Timestamp) -> Vec<Action> {
    let mut seen = Vec::new();
    let mut pending = drain(r);
    while !pending.is_empty() {
        let mut acks = Vec::new();
        for a in pending.drain(..) {
            match a {
                Action::Persist { id, records, mode, .. } => {
                    if mode.is_replace() {
                        disk.clear();
                    }
                    disk.extend(records.into_iter().map(Frame::into_bytes));
                    acks.push(id);
                }
                other => seen.push(other),
            }
        }
        for id in acks {
            r.handle(now, Input::Persisted(id)).unwrap();
            pending.extend(drain(r));
        }
    }
    seen
}

#[test]
fn is_idle_and_next_deadline_none_across_single_and_three_member_lifecycle() {
    // 1-member lifecycle: new -> persist -> propose -> read_barrier -> compact -> recover_new_cluster.
    let mut r1 = Replica::bootstrap(mk_cfg(*b"idle-single-0001", 0, &[0]), T0).unwrap();
    let mut d1 = Vec::new();
    assert!(!r1.is_idle(), "unread startup Persist must not be idle");

    let startup = drain(&mut r1);
    assert!(!r1.is_idle(), "unacked startup Persist in gate must not be idle");
    let Some(Action::Persist { id, records, .. }) = startup.into_iter().next() else {
        panic!("expected startup Persist");
    };
    d1.extend(records.into_iter().map(Frame::into_bytes));
    r1.handle(T0, Input::Persisted(id)).unwrap();
    assert!(drain(&mut r1).is_empty());
    assert!(r1.is_idle());
    assert_eq!(r1.next_deadline(), None);

    // Proposal makes replica non-idle until persisted, committed, and drained.
    r1.propose(Timestamp(10 * MS), Bytes::from_static(b"k=1")).unwrap();
    assert!(!r1.is_idle());
    let out = ack_all_persists(&mut r1, &mut d1, Timestamp(10 * MS));
    assert!(out.iter().any(|a| matches!(a, Action::Committed { .. })));
    assert!(r1.is_idle());
    assert_eq!(r1.next_deadline(), None);

    // Read barrier makes replica non-idle until ReadReady is drained.
    let rid = r1.read_barrier(Timestamp(20 * MS)).unwrap();
    assert!(!r1.is_idle());
    let read_out = ack_all_persists(&mut r1, &mut d1, Timestamp(20 * MS));
    assert!(read_out.iter().any(|a| matches!(a, Action::ReadReady { id, .. } if *id == rid)));
    assert!(r1.is_idle());
    assert_eq!(r1.next_deadline(), None);

    // Compaction makes replica non-idle until checkpoint Persist is acknowledged.
    let through = Slot(r1.emitted_index() - 1);
    let cs = r1.core_state();
    r1.compact(Timestamp(30 * MS), through, cs.clone()).unwrap();
    assert!(!r1.is_idle());
    ack_all_persists(&mut r1, &mut d1, Timestamp(30 * MS));
    assert!(r1.is_idle());
    assert_eq!(r1.next_deadline(), None);

    // recover_new_cluster starts non-idle until its replace:true checkpoint Persist completes.
    let mut rec =
        Replica::recover_new_cluster(mk_cfg(*b"idle-recov-00002", 0, &[0]), through, cs, Timestamp(40 * MS))
            .unwrap();
    let mut rec_disk = Vec::new();
    assert!(!rec.is_idle());
    ack_all_persists(&mut rec, &mut rec_disk, Timestamp(40 * MS));
    assert!(rec.is_idle());
    assert_eq!(rec.next_deadline(), None);

    // 3-member cluster + reconfiguration (4 -> 3 with NodeId(0) retiring cleanly).
    let init = [0u32, 1, 2, 3];
    let mut rs: Vec<Replica> = init
        .iter()
        .map(|&id| Replica::bootstrap(mk_cfg(*b"idle-three-00003", id, &init), T0).unwrap())
        .collect();
    let mut disks = vec![Vec::new(); 4];
    assert!(rs.iter().all(|r| !r.is_idle()));
    drive_cluster(&mut rs, &mut disks, T0);
    for r in &rs {
        assert!(r.is_idle(), "node {} must be idle after startup settle", r.id().0);
        assert_eq!(r.next_deadline(), None);
    }

    // Follower proposal + read barrier settle cleanly.
    rs[1].propose(Timestamp(50 * MS), Bytes::from_static(b"v1")).unwrap();
    assert!(!rs[1].is_idle());
    drive_cluster(&mut rs, &mut disks, Timestamp(50 * MS));
    let bar = rs[2].read_barrier(Timestamp(60 * MS)).unwrap();
    assert!(!rs[2].is_idle());
    let seen = drive_cluster(&mut rs, &mut disks, Timestamp(60 * MS));
    assert!(seen.iter().any(|(i, a)| *i == 2 && matches!(a, Action::ReadReady { id, .. } if *id == bar)));
    for r in &rs {
        assert!(r.is_idle(), "node {} must be idle after proposal+read", r.id().0);
        assert_eq!(r.next_deadline(), None);
    }

    // Reconfiguration: remove NodeId(0), drive s + 64 slots, retire NodeId(0).
    rs[1].propose_reconfiguration(Timestamp(70 * MS), vec![NodeId(1), NodeId(2), NodeId(3)], vec![]).unwrap();
    drive_cluster(&mut rs, &mut disks, Timestamp(70 * MS));
    for k in 0..70u32 {
        if rs[1].metrics().epoch >= 1 {
            break;
        }
        rs[1].propose(Timestamp(80 * MS), Bytes::from(format!("pad-{k}"))).unwrap();
        drive_cluster(&mut rs, &mut disks, Timestamp(80 * MS));
    }
    assert_eq!(rs[1].metrics().epoch, 1);
    for r in &mut rs {
        r.handle_timeout(Timestamp(1_000 * MS)).unwrap();
    }
    let retire_seen = drive_cluster(&mut rs, &mut disks, Timestamp(1_000 * MS));
    assert!(
        retire_seen.iter().any(|(i, a)| *i == 0 && matches!(a, Action::Retired { epoch: 1 })),
        "removed replica 0 must observe Retired"
    );
    for r in &rs {
        assert!(r.is_idle(), "node {} must be idle after reconfig+retire", r.id().0);
        assert_eq!(r.next_deadline(), None);
    }
}

#[test]
fn is_idle_handles_placement_cooldown_observer_polling_and_storage_failure() {
    let members = [0u32, 1, 2];
    let mut rs: Vec<Replica> = members
        .iter()
        .map(|&id| {
            let mut cfg = mk_cfg(*b"idle-place-00004", id, &members);
            cfg.placement = Some(PlacementConfig::default());
            Replica::bootstrap(cfg, T0).unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); 3];
    drive_cluster(&mut rs, &mut disks, T0);
    assert!(rs.iter().all(|r| r.is_idle() && r.next_deadline().is_none()));

    // Committing an App entry activates placement probing (`ACTIVE_FOR = 4s`).
    let write_at = Timestamp(SEC);
    rs[0].propose(write_at, Bytes::from_static(b"activate-placement")).unwrap();
    drive_cluster(&mut rs, &mut disks, write_at);
    for r in &rs {
        assert!(!r.is_idle(), "placement active must not be idle");
        assert!(r.next_deadline().is_some());
    }

    // One probe tick while active still keeps placement active.
    let probe_at = Timestamp(2 * SEC);
    for r in &mut rs {
        r.handle_timeout(probe_at).unwrap();
    }
    drive_cluster(&mut rs, &mut disks, probe_at);
    assert!(!rs[0].is_idle());

    // Past ACTIVE_FOR (4s after write_at = 5s): firing handle_timeout transitions ProbeSchedule to Idle.
    let idle_at = Timestamp(6 * SEC);
    for r in &mut rs {
        r.handle_timeout(idle_at).unwrap();
    }
    drive_cluster(&mut rs, &mut disks, idle_at);
    for r in &rs {
        assert!(r.is_idle(), "placement past ACTIVE_FOR must become idle");
        assert_eq!(r.next_deadline(), None);
    }

    // Active non-voting observer polling keeps `is_idle() == false` and `next_deadline().is_some()`.
    let mut obs_cfg = mk_cfg(*b"idle-place-00004", 10, &members);
    obs_cfg.follow_interval = Some(Duration::from_millis(50));
    let mut obs = Replica::bootstrap(obs_cfg, T0).unwrap();
    let mut obs_disk = Vec::new();
    ack_all_persists(&mut obs, &mut obs_disk, T0);
    assert!(!obs.is_idle(), "actively polling observer must not be idle");
    assert!(obs.next_deadline().is_some());

    // Input::StorageFailed: fenced replica has `is_idle() == false` AND `next_deadline() == None`.
    let mut f = Replica::bootstrap(mk_cfg(*b"idle-fence-00005", 0, &[0]), T0).unwrap();
    let mut f_disk = Vec::new();
    ack_all_persists(&mut f, &mut f_disk, T0);
    assert!(f.is_idle());
    f.propose(Timestamp(10 * MS), Bytes::from_static(b"in-flight")).unwrap();
    let actions = drain(&mut f);
    let _pid = actions
        .iter()
        .find_map(|a| match a {
            Action::Persist { id, .. } => Some(*id),
            _ => None,
        })
        .expect("propose must emit Persist");
    f.handle(Timestamp(11 * MS), Input::StorageFailed).unwrap();
    assert!(!f.is_idle());
    assert_eq!(f.next_deadline(), None);
    let dropped = drain(&mut f);
    assert!(dropped.iter().any(|a| matches!(a, Action::Dropped { reason: DropReason::Fenced, .. })));
    assert!(!f.is_idle(), "fenced replica must stay non-idle even after draining");
    assert_eq!(f.next_deadline(), None, "fenced replica must have no timer deadline");
}

#[test]
fn note_peer_rtt_and_probe_peer_rtt_disabled_behavior() {
    let members = [0u32, 1, 2];

    // Control cluster with probe_peer_rtt = true emits Control (RttProbe) frames;
    // with probe_peer_rtt = false, zero Control frames are emitted.
    let count_control_after_write = |probe_peer_rtt: bool| -> usize {
        let mut rs: Vec<Replica> = members
            .iter()
            .map(|&id| {
                let mut cfg = mk_cfg(*b"rtt-probe-000006", id, &members);
                let mut placement = PlacementConfig::default();
                placement.rtt_source = if probe_peer_rtt { RttSource::Probe } else { RttSource::Injected };
                cfg.placement = Some(placement);
                Replica::bootstrap(cfg, T0).unwrap()
            })
            .collect();
        let mut disks = vec![Vec::new(); 3];
        drive_cluster(&mut rs, &mut disks, T0);
        rs[0].propose(Timestamp(SEC), Bytes::from_static(b"w")).unwrap();
        drive_cluster(&mut rs, &mut disks, Timestamp(SEC));

        let mut control_count = 0usize;
        for step in 2..=4u64 {
            for r in &mut rs {
                r.handle_timeout(Timestamp(step * SEC)).unwrap();
                for a in drain(r) {
                    if let Action::Send(o) = a
                        && o.class() == OutboundClass::Control
                    {
                        control_count += 1;
                    }
                }
            }
        }
        control_count
    };
    assert!(count_control_after_write(true) > 0, "default probe_peer_rtt=true emits RttProbe");
    assert_eq!(count_control_after_write(false), 0, "probe_peer_rtt=false must emit zero RttProbe");

    // note_peer_rtt updates members() RTT, ignores stale timestamps/self/fenced, and does not
    // fail with Error::NotDrained while actions are pending.
    let mut cfg = mk_cfg(*b"rtt-inject-00007", 0, &members);
    let mut placement = PlacementConfig::default();
    placement.rtt_source = RttSource::Injected;
    cfg.placement = Some(placement);
    let mut r = Replica::bootstrap(cfg, T0).unwrap();
    let mut d = Vec::new();
    ack_all_persists(&mut r, &mut d, T0);

    // Leave actions undrained intentionally while calling note_peer_rtt.
    r.propose(Timestamp(10 * SEC), Bytes::from_static(b"undrained")).unwrap();
    r.note_peer_rtt(Timestamp(10 * SEC), NodeId(1), 15 * MS);
    r.note_peer_rtt(Timestamp(9 * SEC), NodeId(1), 999 * MS); // stale timestamp -> ignored
    r.note_peer_rtt(Timestamp(10 * SEC), NodeId(0), 5 * MS); // self -> ignored

    let view = r.members();
    let rtt_of =
        |v: &[quepaxa::MemberView], id: u32| v.iter().find(|m| m.id == NodeId(id)).unwrap().round_trip;
    assert_eq!(rtt_of(&view, 1), Some(15 * MS));
    assert_eq!(rtt_of(&view, 0), None);
    assert_eq!(rtt_of(&view, 2), None);

    // Drain, advance past FRESH_FOR (4s), and confirm stale sample expires from members().
    ack_all_persists(&mut r, &mut d, Timestamp(10 * SEC));
    r.handle_timeout(Timestamp(15 * SEC)).unwrap();
    drain(&mut r);
    assert_eq!(rtt_of(&r.members(), 1), None);

    // Fenced replica ignores note_peer_rtt.
    r.propose(Timestamp(15 * SEC), Bytes::from_static(b"to-fence")).unwrap();
    let _pid = drain(&mut r)
        .into_iter()
        .find_map(|a| match a {
            Action::Persist { id, .. } => Some(id),
            _ => None,
        })
        .unwrap();
    r.handle(Timestamp(15 * SEC), Input::StorageFailed).unwrap();
    drain(&mut r);
    r.note_peer_rtt(Timestamp(16 * SEC), NodeId(2), 12 * MS);
    assert_eq!(rtt_of(&r.members(), 2), None);

    // Cold request_rtt seeding is order-independent across fast-first vs slow-first injection.
    let five = [0u32, 1, 2, 3, 4];
    let make_five_node = |placement: bool| -> Replica {
        let mut c = mk_cfg(*b"rtt-quorum-00008", 0, &five);
        let mut p = PlacementConfig::default();
        p.rtt_source = RttSource::Injected;
        c.placement = placement.then_some(p);
        c.retransmit_interval = Duration::from_millis(10);
        c.hedge_max = Duration::from_secs(1);
        let mut rep = Replica::bootstrap(c, T0).unwrap();
        let mut disk = Vec::new();
        ack_all_persists(&mut rep, &mut disk, T0);
        rep
    };

    let mut fast_first = make_five_node(true);
    fast_first.note_peer_rtt(Timestamp(MS), NodeId(1), MS);
    fast_first.note_peer_rtt(Timestamp(MS), NodeId(2), 200 * MS);
    fast_first.note_peer_rtt(Timestamp(MS), NodeId(3), 220 * MS);
    fast_first.note_peer_rtt(Timestamp(MS), NodeId(4), 240 * MS);

    let mut slow_first = make_five_node(true);
    slow_first.note_peer_rtt(Timestamp(MS), NodeId(4), 240 * MS);
    slow_first.note_peer_rtt(Timestamp(MS), NodeId(3), 220 * MS);
    slow_first.note_peer_rtt(Timestamp(MS), NodeId(2), 200 * MS);
    slow_first.note_peer_rtt(Timestamp(MS), NodeId(1), MS);

    for rep in [&mut fast_first, &mut slow_first] {
        rep.propose(Timestamp(2 * MS), Bytes::from_static(b"cold-slot")).unwrap();
        let mut disk = Vec::new();
        ack_all_persists(rep, &mut disk, Timestamp(2 * MS));
    }
    assert_eq!(
        fast_first.next_deadline(),
        slow_first.next_deadline(),
        "cold request_rtt seeding must be independent of peer injection order"
    );
    // Majority median of [1ms, 200ms, 220ms, 240ms] (with self=0ms) is 200ms -> resend wait = 400ms.
    assert_eq!(fast_first.next_deadline(), Some(Timestamp(2 * MS + 400 * MS)));

    // Without placement, fast-first vs slow-first also converges to the same conservative max RTT.
    let mut no_place_a = make_five_node(false);
    no_place_a.note_peer_rtt(Timestamp(MS), NodeId(1), MS);
    no_place_a.note_peer_rtt(Timestamp(MS), NodeId(4), 240 * MS);
    let mut no_place_b = make_five_node(false);
    no_place_b.note_peer_rtt(Timestamp(MS), NodeId(4), 240 * MS);
    no_place_b.note_peer_rtt(Timestamp(MS), NodeId(1), MS);
    for rep in [&mut no_place_a, &mut no_place_b] {
        rep.propose(Timestamp(2 * MS), Bytes::from_static(b"cold-slot")).unwrap();
        let mut disk = Vec::new();
        ack_all_persists(rep, &mut disk, Timestamp(2 * MS));
    }
    assert_eq!(no_place_a.next_deadline(), no_place_b.next_deadline());
    assert_eq!(no_place_a.next_deadline(), Some(Timestamp(2 * MS + 480 * MS)));
}

#[test]
fn replica_and_public_api_type_sizes_stay_bounded() {
    #[cfg(not(quepaxa_model))]
    assert!(
        core::mem::size_of::<Replica>() <= 2560,
        "Replica size {} exceeded 2560-byte budget",
        core::mem::size_of::<Replica>()
    );
    #[cfg(quepaxa_model)]
    assert!(
        core::mem::size_of::<Replica>() <= 2688,
        "Replica (model) size {} exceeded 2688-byte budget",
        core::mem::size_of::<Replica>()
    );
    assert!(core::mem::size_of::<Config>() <= 256, "Config size: {}", core::mem::size_of::<Config>());
    assert!(core::mem::size_of::<Action>() <= 96, "Action size: {}", core::mem::size_of::<Action>());
    assert!(core::mem::size_of::<Input>() <= 48, "Input size: {}", core::mem::size_of::<Input>());
    assert!(core::mem::size_of::<Outbound>() <= 80, "Outbound size: {}", core::mem::size_of::<Outbound>());
}

#[test]
fn non_member_note_peer_rtt_does_not_seed_cold_request_rtt() {
    let mut cfg = Config::new([11; 16], NodeId(0), vec![NodeId(0), NodeId(1), NodeId(2)], [12; 32]);
    cfg.placement = None;
    cfg.retransmit_interval = Duration::from_millis(100);
    cfg.hedge_max = Duration::from_secs(1);
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut disk = Vec::new();
    ack_all_persists(&mut r, &mut disk, Timestamp(0));

    // Peer 99 is not a committed member: even an RTT above retransmit_interval must not seed request_rtt.
    r.note_peer_rtt(Timestamp(MS), NodeId(99), 200 * MS);
    r.propose(Timestamp(2 * MS), Bytes::from_static(b"non-member-rtt")).unwrap();
    ack_all_persists(&mut r, &mut disk, Timestamp(2 * MS));
    assert_eq!(r.next_deadline(), Some(Timestamp(2 * MS + 100 * MS)));
}
