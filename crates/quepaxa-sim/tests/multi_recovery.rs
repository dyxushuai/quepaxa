//! End-to-end multi-group recovery, snapshot budget, and batch-API simulation tests (`FR-M16`).

use bytes::Bytes;
use quepaxa::{Config, Input, NodeId, Replica, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiAction, MultiShard, MultiShardConfig, ShardId, SnapshotBudget,
    SnapshotBudgetConfig, SnapshotRequest,
};
use quepaxa_sim::multi::{MultiSim, MultiSimConfig};

/// `QPX_SIM_SEEDS`, or `default`.
fn seed_count(default: u64) -> u64 {
    std::env::var("QPX_SIM_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}

fn drain_shard_persists(shard: &mut MultiShard, now: Timestamp) -> Vec<MultiAction> {
    let mut all = Vec::new();
    let mut out = Vec::new();
    loop {
        out.clear();
        shard.poll_actions(&mut out);
        if out.is_empty() {
            break;
        }
        let mut pids = Vec::new();
        for a in out.drain(..) {
            if let MultiAction::Persist(ref pb) = a {
                pids.push(pb.id);
            }
            all.push(a);
        }
        for pid in pids {
            shard.handle_persisted(now, pid).unwrap();
        }
    }
    all
}

#[test]
fn multi_sim_survives_storage_failures_with_crash_recovery() {
    let mut total_storage_failures = 0;
    let mut total_crashes = 0;
    for i in 0..seed_count(1) {
        let seed = 31 + i;
        let mut cfg = MultiSimConfig::hostile(seed);
        cfg.storage_fail_per_mille = 40;
        cfg.crash_per_mille = 80;
        cfg.fault_phase_ms = 1_500;
        cfg.settle_phase_ms = 3_000;
        let report = MultiSim::new(cfg).run().unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        total_storage_failures += report.storage_failures;
        total_crashes += report.crashes;
        assert!(report.commits_total > 0, "seed {seed}: expected commits");
    }
    assert!(total_storage_failures > 0, "expected simulated storage failures across seeds");
    assert!(total_crashes > 0, "expected crashes to recover fenced shards across seeds");
}

#[test]
fn snapshot_needed_budget_install_and_recover_group_cluster_batches() {
    let gid = GroupId(200);
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];

    // Peers 0 and 1 run standalone Replicas, commit entries, and compact at `through`.
    let mut p0 =
        Replica::new(Config::new(gid.to_cluster_id(), NodeId(0), members.clone(), [1; 32]), [], Timestamp(0))
            .unwrap();
    let mut p1 =
        Replica::new(Config::new(gid.to_cluster_id(), NodeId(1), members.clone(), [2; 32]), [], Timestamp(0))
            .unwrap();
    let mut net = std::collections::VecDeque::<(u32, Bytes)>::new();
    let drive_two =
        |p0: &mut Replica, p1: &mut Replica, net: &mut std::collections::VecDeque<(u32, Bytes)>| {
            let mut acts = Vec::new();
            loop {
                for r in [&mut *p0, &mut *p1] {
                    r.poll_actions(&mut acts);
                    for a in acts.drain(..) {
                        match a {
                            quepaxa::Action::Persist { id, then, .. } => {
                                for o in then {
                                    if o.to.0 < 2 {
                                        net.push_back((o.to.0, o.frame.into_bytes()));
                                    }
                                }
                                r.handle(Timestamp(10), Input::Persisted(id)).unwrap();
                            }
                            quepaxa::Action::Send(o) if o.to.0 < 2 => {
                                net.push_back((o.to.0, o.frame.into_bytes()));
                            }
                            _ => {}
                        }
                    }
                }
                let Some((dst, bytes)) = net.pop_front() else { break };
                if dst == 0 {
                    p0.handle(Timestamp(10), Input::Message(bytes)).unwrap();
                } else {
                    p1.handle(Timestamp(10), Input::Message(bytes)).unwrap();
                }
            }
        };
    drive_two(&mut p0, &mut p1, &mut net);
    let _ = p0.propose(Timestamp(10), Bytes::from_static(b"k0:snap")).unwrap();
    drive_two(&mut p0, &mut p1, &mut net);
    let _ = p0.propose(Timestamp(10), Bytes::from_static(b"k1:snap")).unwrap();
    drive_two(&mut p0, &mut p1, &mut net);
    let through = Slot(p0.emitted_index() - 1);
    let cs = p0.core_state();
    p0.compact(Timestamp(11), through, cs.clone()).unwrap();
    p1.compact(Timestamp(11), through, p1.core_state()).unwrap();
    drive_two(&mut p0, &mut p1, &mut net);

    // Lagging node 2 inside MultiShard receives a message/read from p0, emits SnapshotNeeded,
    // acquires a SnapshotBudget permit, and installs the snapshot (`Ok(true)`).
    let mut s2 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let c2 = Config::new(gid.to_cluster_id(), NodeId(2), members.clone(), [3; 32]);
    s2.create_group(Timestamp(0), GroupSpec::new(gid, c2)).unwrap();
    let _ = drain_shard_persists(&mut s2, Timestamp(0));

    let _ = s2.read_barrier_batch(Timestamp(12), [gid]);
    let mut needed = Vec::new();
    for step in 0..8 {
        let now = Timestamp(12 + step * 100_000_000);
        if step > 0 {
            s2.handle_timeout(now).unwrap();
        }
        let s2_out = drain_shard_persists(&mut s2, now);
        for a in s2_out {
            if let MultiAction::SendBatch(b) = a {
                for f in b.frames {
                    match b.to.0 {
                        0 => p0.handle(now, Input::Message(f.into_bytes())).unwrap(),
                        1 => p1.handle(now, Input::Message(f.into_bytes())).unwrap(),
                        _ => {}
                    }
                }
            } else {
                needed.push(a);
            }
        }
        for p in [&mut p0, &mut p1] {
            let mut pa = Vec::new();
            p.poll_actions(&mut pa);
            for a in pa {
                if let quepaxa::Action::Send(o) = a
                    && o.to == NodeId(2)
                {
                    s2.handle_message(now, o.frame.into_bytes()).unwrap();
                }
            }
        }
        needed.extend(drain_shard_persists(&mut s2, now));
        if needed.iter().any(|a| matches!(a, MultiAction::SnapshotNeeded { .. })) {
            break;
        }
    }
    let (peer, snap_slot) = needed
        .iter()
        .find_map(|a| match a {
            MultiAction::SnapshotNeeded { group, peer, through } if *group == gid => Some((*peer, *through)),
            _ => None,
        })
        .expect("expected SnapshotNeeded from compacted peer");
    assert!(snap_slot <= through);

    let mut budget =
        SnapshotBudget::new(SnapshotBudgetConfig { max_concurrent: 1, max_inflight_bytes: 8192 });
    let permit = budget
        .request(SnapshotRequest { group: gid, peer, through, estimated_bytes: 4096 })
        .expect("budget must grant permit");
    assert!(s2.install_snapshot(Timestamp(14), gid, through, cs.clone()).unwrap());
    let _ = drain_shard_persists(&mut s2, Timestamp(14));
    assert!(budget.release(permit.id).is_empty());
    assert_eq!(s2.group_stats(gid).unwrap().emitted_index, through.0 + 1);

    // UnknownGroupMessage + recover_group_cluster + propose_batch.
    let g_new = GroupId(201);
    let mut pkt_r = Replica::new(
        Config::new(GroupId(999).to_cluster_id(), NodeId(0), vec![NodeId(0), NodeId(1)], [8; 32]),
        [],
        Timestamp(0),
    )
    .unwrap();
    let mut pa = Vec::new();
    pkt_r.poll_actions(&mut pa);
    if let quepaxa::Action::Persist { id, .. } = pa.remove(0) {
        pkt_r.handle(Timestamp(0), Input::Persisted(id)).unwrap();
    }
    pkt_r.poll_actions(&mut pa);
    let _ = pkt_r.propose(Timestamp(1), Bytes::from_static(b"unk")).unwrap();
    pkt_r.poll_actions(&mut pa);
    let unk = pa
        .into_iter()
        .find_map(|a| match a {
            quepaxa::Action::Send(o) => Some(o.frame.into_bytes()),
            quepaxa::Action::Persist { then, .. } => then.into_iter().next().map(|o| o.frame.into_bytes()),
            _ => None,
        })
        .unwrap();
    s2.handle_message(Timestamp(15), unk).unwrap();
    assert!(
        drain_shard_persists(&mut s2, Timestamp(15))
            .iter()
            .any(|a| matches!(a, MultiAction::UnknownGroupMessage { .. }))
    );

    let c_new = Config::new(g_new.to_cluster_id(), NodeId(0), vec![NodeId(0)], [9; 32]);
    s2.recover_group_cluster(Timestamp(16), GroupSpec::new(g_new, c_new), through, cs).unwrap();
    let _ = drain_shard_persists(&mut s2, Timestamp(16));
    let res = s2.propose_batch(
        Timestamp(17),
        [(g_new, Bytes::from_static(b"b1")), (g_new, Bytes::from_static(b"b2"))],
    );
    assert!(res.into_iter().all(|r| r.is_ok()));
    let committed = drain_shard_persists(&mut s2, Timestamp(17));
    assert!(committed.iter().any(|a| matches!(a, MultiAction::Commit { group, slot, .. } if *group == g_new && *slot == Slot(through.0 + 1))));
}
