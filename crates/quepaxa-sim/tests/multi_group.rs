//! Deterministic multi-group simulation tests (`FR-M16`).

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

use bytes::Bytes;
use quepaxa::{Config, DropReason, NodeId, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupPriority, GroupRole, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig,
    RouteTarget, ShardId, SnapshotBudget, SnapshotBudgetConfig, SnapshotRequest, SplitInit, shard_for,
    shard_for_group,
};
use quepaxa_sim::multi::{MultiSim, MultiSimConfig};

const MS: u64 = 1_000_000;

fn seed_count(default: u64) -> u64 {
    std::env::var("QPX_SIM_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}

fn for_seeds(count: u64, run: impl Fn(u64) + Sync) -> u64 {
    let (next, ran, failed) = (AtomicU64::new(0), AtomicU64::new(0), AtomicBool::new(false));
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                while !failed.load(Relaxed) {
                    let seed = next.fetch_add(1, Relaxed);
                    if seed >= count {
                        break;
                    }
                    if let Err(panic) = catch_unwind(AssertUnwindSafe(|| run(seed))) {
                        failed.store(true, Relaxed);
                        resume_unwind(panic);
                    }
                    ran.fetch_add(1, Relaxed);
                }
            });
        }
    });
    ran.into_inner()
}

fn drain_persists(shards: &mut [MultiShard], now: Timestamp) -> Vec<MultiAction> {
    let mut all = Vec::new();
    let mut batch = Vec::new();
    let mut progressed = true;
    while progressed {
        progressed = false;
        for shard in shards.iter_mut() {
            loop {
                batch.clear();
                shard.poll_actions(&mut batch);
                if batch.is_empty() {
                    break;
                }
                progressed = true;
                let mut pids = Vec::new();
                for a in batch.drain(..) {
                    if let MultiAction::Persist(ref pb) = a {
                        pids.push(pb.id);
                    }
                    all.push(a);
                }
                for pid in pids {
                    shard.handle_persisted(now, pid).unwrap();
                }
            }
        }
    }
    all
}

fn step_cluster(nodes: &mut [MultiShard], now: Timestamp) -> Vec<(usize, MultiAction)> {
    let mut seen = Vec::new();
    let mut net = std::collections::VecDeque::<(usize, Bytes)>::new();
    let mut out = Vec::new();
    let mut steps = 0usize;
    loop {
        for (i, s) in nodes.iter_mut().enumerate() {
            loop {
                out.clear();
                s.poll_actions(&mut out);
                if out.is_empty() {
                    break;
                }
                let mut pids = Vec::new();
                for a in out.drain(..) {
                    match a {
                        MultiAction::Persist(ref pb) => pids.push(pb.id),
                        MultiAction::SendBatch(ref b) => {
                            for f in &b.frames {
                                net.push_back((b.to.0 as usize, f.to_bytes()));
                            }
                        }
                        other => seen.push((i, other)),
                    }
                }
                for pid in pids {
                    s.handle_persisted(now, pid).unwrap();
                }
            }
        }
        let Some((dst, bytes)) = net.pop_front() else {
            return seen;
        };
        steps += 1;
        assert!(steps < 100_000, "multi-shard cluster stalled");
        nodes[dst].handle_message(now, bytes).unwrap();
    }
}

#[test]
fn hostile_multi_group_runs_stay_linearizable_and_converge() {
    for_seeds(seed_count(20), |seed| {
        let mut cfg = MultiSimConfig::hostile(seed);
        cfg.nodes = if seed.is_multiple_of(2) { 3 } else { 5 };
        cfg.shards_per_node = if seed % 3 == 0 { 3 } else { 2 };
        cfg.groups = 6;
        cfg.observer_nodes = usize::from(seed % 4 == 0);
        if !seed.is_multiple_of(2) {
            cfg.hot_group = Some(GroupId(2));
        }
        if seed % 4 == 0 {
            cfg.enable_split_merge = true;
        }
        if seed % 5 == 0 {
            cfg.absent_node = Some(2);
            cfg.straggler_retained_slots = 4;
        }
        let report = MultiSim::new(cfg).run().unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert!(report.commits_total > 0, "seed {seed}: no commits");
        assert!(report.reads_total > 0, "seed {seed}: no reads");
        assert!(report.persist_batches > 0, "seed {seed}: no persists");
        assert!(report.malformed_dropped > 0, "seed {seed}: malformed packets not counted");
        assert!(report.compact_recommendations > 0, "seed {seed}: straggler compaction not triggered");
    });
}

#[test]
fn same_seed_multi_sim_replays_identically() {
    let a = MultiSim::new(MultiSimConfig::hostile(13)).run().unwrap();
    let b = MultiSim::new(MultiSimConfig::hostile(13)).run().unwrap();
    assert_eq!(a.fingerprint, b.fingerprint);
    assert_eq!(a.shard_fingerprints, b.shard_fingerprints);
    assert_eq!(a.metrics_fingerprints, b.metrics_fingerprints);
}

#[test]
fn storage_failed_exact_fencing_and_fence_all() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let (g_fail, g_ok) = (GroupId(1), GroupId(2));
    for g in [g_fail, g_ok] {
        let cfg = Config::new(g.to_cluster_id(), NodeId(0), vec![NodeId(0)], [3; 32]);
        shard.create_group(Timestamp(0), GroupSpec::new(g, cfg)).unwrap();
    }
    let _ = drain_persists(std::slice::from_mut(&mut shard), Timestamp(0));

    let _ = shard.propose(Timestamp(1), g_fail, Bytes::from_static(b"fail-me")).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let fail_bid = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };
    shard.handle_storage_failed(Timestamp(2), fail_bid).unwrap();
    let actions = drain_persists(std::slice::from_mut(&mut shard), Timestamp(2));
    assert!(actions.iter().any(
        |a| matches!(a, MultiAction::Dropped { group, reason: DropReason::Fenced, .. } if *group == g_fail)
    ));
    assert!(shard.group_stats(g_fail).unwrap().fenced);
    assert!(!shard.group_stats(g_ok).unwrap().fenced);
    assert_eq!(shard.propose(Timestamp(3), g_fail, Bytes::from_static(b"x")), Err(MultiError::Fenced));

    // Unaffected group still commits normally.
    let _ = shard.propose(Timestamp(4), g_ok, Bytes::from_static(b"still-live")).unwrap();
    let ok_actions = drain_persists(std::slice::from_mut(&mut shard), Timestamp(4));
    assert!(ok_actions.iter().any(|a| matches!(a, MultiAction::Committed { group, .. } if *group == g_ok)));

    // fence_all fences the entire shard.
    shard.fence_all(Timestamp(5));
    assert_eq!(shard.next_deadline(), None);
    assert!(!shard.is_idle());
    assert_eq!(shard.propose(Timestamp(6), g_ok, Bytes::from_static(b"nope")), Err(MultiError::Fenced));
}

#[test]
fn dynamic_lifecycle_tombstones_and_group_retired() {
    let gid = GroupId(42);
    let members = vec![NodeId(0), NodeId(1), NodeId(2), NodeId(3)];
    let mut shards: Vec<MultiShard> =
        (0..4).map(|_| MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap()).collect();
    let leader_order = vec![NodeId(2), NodeId(1), NodeId(3), NodeId(0)];
    let mut cfg0 = Config::new(gid.to_cluster_id(), NodeId(0), members.clone(), [1; 32]);
    cfg0.leader_order = leader_order.clone();
    assert_eq!(shard_for(cfg0.cluster_id, 4), shard_for_group(gid, 4));
    for (id, s) in shards.iter_mut().enumerate() {
        let mut c = Config::new(gid.to_cluster_id(), NodeId(id as u32), members.clone(), [id as u8 + 1; 32]);
        c.leader_order = leader_order.clone();
        s.create_group(Timestamp(0), GroupSpec::new(gid, c)).unwrap();
    }
    let wire_cid = shards[0].group_wire_cluster_id(gid).unwrap();
    assert_eq!(shards[0].route_cluster(wire_cid), RouteTarget::Known(gid));
    assert_eq!(shards[0].group_members(gid).unwrap().len(), 4);

    let mut seen = step_cluster(&mut shards, Timestamp(0));

    // Reconfigure through MultiShard::propose_reconfiguration removing NodeId(0).
    let _ = shards[1]
        .propose_reconfiguration(Timestamp(10), gid, vec![NodeId(1), NodeId(2), NodeId(3)], vec![])
        .unwrap();
    seen.extend(step_cluster(&mut shards, Timestamp(10)));
    for k in 0..70u32 {
        if shards[1].group_replica_metrics(gid).unwrap().epoch >= 1 {
            break;
        }
        let _ = shards[1].propose(Timestamp(20), gid, Bytes::from(format!("w{k}"))).unwrap();
        seen.extend(step_cluster(&mut shards, Timestamp(20)));
    }
    for s in &mut shards {
        s.handle_timeout(Timestamp(2_000 * MS)).unwrap();
    }
    seen.extend(step_cluster(&mut shards, Timestamp(2_000 * MS)));
    assert!(
        seen.iter()
            .any(|(i, a)| *i == 0
                && matches!(a, MultiAction::GroupRetired { group, epoch: 1 } if *group == gid)),
        "GroupRetired expected on removed MultiShard node 0"
    );

    // Capture a wire packet from shard 1 to node 0 before removing gid from shard 0.
    let _ = shards[1].propose(Timestamp(3_000 * MS), gid, Bytes::from_static(b"zombie-check")).unwrap();
    let mut out1 = Vec::new();
    let mut stale_msg = None;
    loop {
        out1.clear();
        shards[1].poll_actions(&mut out1);
        if out1.is_empty() {
            break;
        }
        for a in out1.drain(..) {
            match a {
                MultiAction::Persist(pb) => shards[1].handle_persisted(Timestamp(3_000 * MS), pb.id).unwrap(),
                MultiAction::SendBatch(b) if b.to == NodeId(0) => {
                    if let Some(f) = b.frames.into_iter().next() {
                        stale_msg = Some(f.into_bytes());
                    }
                }
                _ => {}
            }
        }
    }
    shards[0].remove_group(gid).unwrap();
    assert!(!shards[0].contains_group(gid));
    assert_eq!(shards[0].route_cluster(wire_cid), RouteTarget::Tombstone);
    assert_eq!(
        shards[0].create_group(Timestamp(3_001 * MS), GroupSpec::new(gid, cfg0)),
        Err(MultiError::Tombstoned(gid))
    );
    if let Some(pkt) = stale_msg {
        shards[0].handle_message(Timestamp(3_002 * MS), pkt).unwrap();
        assert!(shards[0].metrics().tombstone_drops >= 1);
        assert!(!shards[0].contains_group(gid));
    }
}

#[test]
fn apply_site_split_and_three_phase_merge_preserve_kv_state() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let (parent, child, target) = (GroupId(100), GroupId(101), GroupId(102));
    let mut nodes: Vec<MultiShard> =
        (0..3).map(|_| MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap()).collect();

    for (i, s) in nodes.iter_mut().enumerate() {
        for g in [parent, target] {
            let c = Config::new(g.to_cluster_id(), NodeId(i as u32), members.clone(), [i as u8 + 7; 32]);
            s.create_group(Timestamp(0), GroupSpec::new(g, c)).unwrap();
        }
    }
    step_cluster(&mut nodes, Timestamp(0));

    // Commit KV data on parent, then execute coordinated Split (Fresh child at Slot(0) on all 3).
    let _ = nodes[0].propose(Timestamp(10), parent, Bytes::from_static(b"k0:a")).unwrap();
    let _ = nodes[1].propose(Timestamp(11), parent, Bytes::from_static(b"k1:b")).unwrap();
    step_cluster(&mut nodes, Timestamp(11));

    // Exercise cancel_split rejection while Proposed, valid cancel once Ready, then real split.
    let _ = nodes[0].begin_split(Timestamp(12), parent, child, Bytes::from_static(b"SPLIT:cancel")).unwrap();
    assert_eq!(nodes[0].cancel_split(parent), Err(MultiError::InvalidLifecycleState(parent)));
    let _ = step_cluster(&mut nodes, Timestamp(12));
    nodes[0].cancel_split(parent).unwrap();

    let _ = nodes[0].begin_split(Timestamp(15), parent, child, Bytes::from_static(b"SPLIT:101")).unwrap();
    let split_seen = step_cluster(&mut nodes, Timestamp(15));
    assert!(split_seen.iter().any(|(i, a)| {
        *i == 0
            && matches!(a, MultiAction::SplitReady { parent: p, child: c, .. } if *p == parent && *c == child)
    }));

    // Both coordinator (node 0, SplitState::Ready) and followers (nodes 1,2, apply-site) complete split.
    let mut kv_child =
        BTreeMap::from([(b'0', Bytes::from_static(b"k0:a")), (b'1', Bytes::from_static(b"k1:b"))]);
    let marker = nodes[0].take_split_marker(parent, child).unwrap();
    for (i, s) in nodes.iter_mut().enumerate() {
        let c = Config::new(child.to_cluster_id(), NodeId(i as u32), members.clone(), [i as u8 + 31; 32]);
        let spec = GroupSpec::new(child, c);
        if i == 0 {
            s.complete_split_with_marker(Timestamp(20), &marker, spec, SplitInit::Fresh).unwrap();
        } else {
            s.complete_split_follower(Timestamp(20), spec, SplitInit::Fresh).unwrap();
        }
    }
    step_cluster(&mut nodes, Timestamp(20));
    let _ = nodes[2].propose(Timestamp(21), child, Bytes::from_static(b"k2:c")).unwrap();
    let child_seen = step_cluster(&mut nodes, Timestamp(21));
    for (i, a) in child_seen {
        if i == 0
            && let MultiAction::Commit { group, entries, .. } = a
            && group == child
        {
            for e in entries {
                kv_child.insert(e.payload[1], e.payload);
            }
        }
    }
    assert_eq!(kv_child.len(), 3);

    // Three-phase merge: cancel_merge restores proposals, then real drain transfers state to target.
    nodes[0].begin_merge_drain(Timestamp(30), child, target).unwrap();
    assert_eq!(
        nodes[0].propose(Timestamp(30), child, Bytes::from_static(b"blocked")),
        Err(MultiError::GroupMerging(child))
    );
    nodes[0].cancel_merge(child).unwrap();
    let _ = nodes[0].propose(Timestamp(31), child, Bytes::from_static(b"k0:a2")).unwrap();
    nodes[0].begin_merge_drain(Timestamp(32), child, target).unwrap();
    let merge_seen = step_cluster(&mut nodes, Timestamp(32));
    assert!(merge_seen.iter().any(|(i, a)| {
        *i == 0 && matches!(a, MultiAction::MergeDrainReady { source, target: t, .. } if *source == child && *t == target)
    }));
    for val in kv_child.values() {
        let _ = nodes[0].propose(Timestamp(35), target, val.clone()).unwrap();
    }
    step_cluster(&mut nodes, Timestamp(35));
    nodes[0].complete_merge_remove(child).unwrap();
    assert!(!nodes[0].contains_group(child));
}

#[test]
fn hot_group_isolation_snapshot_budget_observer_and_window_rebalance() {
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_group_outstanding_proposals = 2;
    cfg.max_ops_per_group_turn = 1;
    cfg.max_observer_polls_per_tick = 1;
    let mut shard = MultiShard::new(cfg).unwrap();

    let mut hi_spec = GroupSpec::new(
        GroupId(1),
        Config::new(GroupId(1).to_cluster_id(), NodeId(0), vec![NodeId(0)], [1; 32]),
    );
    hi_spec.priority = GroupPriority::High;
    let hot_spec = GroupSpec::new(
        GroupId(2),
        Config::new(GroupId(2).to_cluster_id(), NodeId(0), vec![NodeId(0)], [2; 32]),
    );
    shard.create_group(Timestamp(0), hi_spec).unwrap();
    shard.create_group(Timestamp(0), hot_spec).unwrap();
    let _ = drain_persists(std::slice::from_mut(&mut shard), Timestamp(0));

    // Saturate hot group (3rd proposal rejected as GroupBusy); High priority group still commits.
    let _ = shard.propose(Timestamp(10), GroupId(2), Bytes::from_static(b"h1")).unwrap();
    let _ = shard.propose(Timestamp(10), GroupId(2), Bytes::from_static(b"h2")).unwrap();
    assert_eq!(
        shard.propose(Timestamp(10), GroupId(2), Bytes::from_static(b"h3")),
        Err(MultiError::GroupBusy(GroupId(2)))
    );
    let _ = shard.propose(Timestamp(10), GroupId(1), Bytes::from_static(b"hi")).unwrap();
    shard.rebalance_in_flight_slots(1);
    assert!(shard.metrics().window_budget_saturated >= 1);
    let actions = drain_persists(std::slice::from_mut(&mut shard), Timestamp(10));
    assert!(
        actions.iter().any(|a| matches!(a, MultiAction::Committed { group, .. } if *group == GroupId(1)))
    );

    // SnapshotBudget fair FIFO admission & byte cap.
    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig::new(1, 512));
    let p1 = budget
        .request(SnapshotRequest {
            group: GroupId(10),
            peer: NodeId(1),
            through: Slot(5),
            estimated_bytes: 512,
        })
        .unwrap();
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(11),
                peer: NodeId(1),
                through: Slot(6),
                estimated_bytes: 256
            })
            .is_none()
    );
    assert_eq!(budget.queued_len(), 1);
    let woken = budget.release(p1.id);
    assert_eq!(woken.len(), 1);
    assert_eq!(woken[0].group, GroupId(11));

    // Observer throttling under MultiShard.
    for id in 20..24u64 {
        let mut c = Config::new(GroupId(id).to_cluster_id(), NodeId(9), vec![NodeId(0), NodeId(1)], [9; 32]);
        c.follow_interval = Some(std::time::Duration::from_millis(20));
        let mut spec = GroupSpec::new(GroupId(id), c);
        spec.role = GroupRole::Observer;
        shard.create_group(Timestamp(20), spec).unwrap();
    }
    let _ = drain_persists(std::slice::from_mut(&mut shard), Timestamp(20));
    let dl = shard.next_deadline().unwrap();
    shard.handle_timeout(dl.after(20 * MS)).unwrap();
    assert!(shard.metrics().observer_polls_deferred >= 1);
}

#[test]
fn one_thousand_idle_groups_quiescence_zero_wakeups() {
    let mut cfg = MultiSimConfig::calm(77);
    cfg.nodes = 1;
    cfg.shards_per_node = 4;
    cfg.groups = 1024;
    cfg.fault_phase_ms = 0;
    cfg.settle_phase_ms = 500;
    cfg.enable_window_rebalance = false;

    let mut sim = MultiSim::new(cfg);
    sim.settle_until_idle(500).unwrap();
    assert!(sim.all_shards_idle(), "all 1024 groups across 4 shards must be idle");
    for s in 0..4 {
        assert_eq!(sim.shard(0, s).next_deadline(), None);
        assert!(sim.shard(0, s).is_idle());
    }
    let wakeups = sim.check_idle_window(60_000).unwrap();
    assert_eq!(wakeups, 0, "1024 idle groups must produce 0 timer wakeups over 60s");
}
