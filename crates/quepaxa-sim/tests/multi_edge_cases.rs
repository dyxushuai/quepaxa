//! Edge-case acceptance tests for `MultiShard` compaction, split/merge aborts/conflicts,
//! `SplitReady::core_state == None` skew guard, `fence_group`, and turn-bounded hot-group isolation.

use std::collections::VecDeque;

use bytes::Bytes;
use quepaxa::{Config, DropReason, Frame, NodeId, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId, SplitInit,
};
use quepaxa_sim::multi::{MultiSim, MultiSimConfig};

const MS: u64 = 1_000_000;

/// `QPX_SIM_SEEDS`, or `default`.
fn seed_count(default: u64) -> u64 {
    std::env::var("QPX_SIM_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}

fn drain_to_wal(shard: &mut MultiShard, wal: &mut Vec<Bytes>, now: Timestamp) -> Vec<MultiAction> {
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
                for gp in &pb.groups {
                    if gp.replace {
                        wal.clear();
                    }
                    wal.extend(gp.records.iter().cloned().map(Frame::into_bytes));
                }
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
fn compact_group_resets_durable_bytes_cooldown_and_replays_replace_wal() {
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.straggler_retained_slots = 2;
    cfg.straggler_cooldown_ns = 100 * MS;
    let mut shard = MultiShard::new(cfg).unwrap();
    let gid = GroupId(10);
    let rcfg = Config::new(gid.to_cluster_id(), NodeId(0), vec![NodeId(0)], [7; 32]);
    shard.create_group(Timestamp(0), GroupSpec::new(gid, rcfg.clone())).unwrap();
    let mut wal = Vec::new();
    let _ = drain_to_wal(&mut shard, &mut wal, Timestamp(0));

    for i in 0..3u64 {
        let _ = shard.propose(Timestamp(10 + i), gid, Bytes::from(format!("v{i}"))).unwrap();
        let _ = drain_to_wal(&mut shard, &mut wal, Timestamp(10 + i));
    }
    let stats_before = shard.group_stats(gid).unwrap();
    assert!(stats_before.durable_bytes_since_compact > 0);
    assert!(stats_before.retained_slots >= 2);
    assert!(shard.metrics().straggler_recommendations >= 1);

    let recs_before = shard.metrics().straggler_recommendations;
    let _ = shard.propose(Timestamp(20), gid, Bytes::from_static(b"cooldown-check")).unwrap();
    let _ = drain_to_wal(&mut shard, &mut wal, Timestamp(20));
    assert_eq!(shard.metrics().straggler_recommendations, recs_before, "cooldown must suppress repeat");

    let (through, cs) = shard.group_core_state(gid).unwrap();
    shard.compact_group(Timestamp(30), gid, through, cs).unwrap();
    let compact_actions = drain_to_wal(&mut shard, &mut wal, Timestamp(30));
    let checkpoint_bytes: u64 = compact_actions
        .iter()
        .find_map(|a| match a {
            MultiAction::Persist(pb) if pb.groups.iter().all(|g| g.replace) => Some(pb.total_bytes()),
            _ => None,
        })
        .expect("compact_group must emit replace:true PersistBatch");
    assert_eq!(shard.group_stats(gid).unwrap().durable_bytes_since_compact, checkpoint_bytes);
    assert!(checkpoint_bytes < stats_before.durable_bytes_since_compact);
    assert_eq!(shard.group_stats(gid).unwrap().retained_slots, 0);

    // Recover from the `replace: true` checkpoint WAL and commit at `through + 1`.
    let mut recovered = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    recovered.recover_group(Timestamp(40), GroupSpec::new(gid, rcfg), wal.clone()).unwrap();
    let _ = drain_to_wal(&mut recovered, &mut wal, Timestamp(40));
    assert_eq!(recovered.group_emitted_index(gid), Some(through.0 + 1));
    let _ = recovered.propose(Timestamp(41), gid, Bytes::from_static(b"post-compact")).unwrap();
    let post = drain_to_wal(&mut recovered, &mut wal, Timestamp(41));
    assert!(
        post.iter()
            .any(|a| matches!(a, MultiAction::Commit { group, slot, .. } if *group == gid && *slot == Slot(through.0 + 1)))
    );
}

#[test]
fn split_and_merge_aborts_conflicts_invalid_states_and_fence_group() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let (g_split, g_merge, g_healthy, child, target) =
        (GroupId(1), GroupId(2), GroupId(3), GroupId(4), GroupId(5));
    for g in [g_split, g_merge, g_healthy, target] {
        let c = Config::new(g.to_cluster_id(), NodeId(0), vec![NodeId(0), NodeId(1)], [g.0 as u8; 32]);
        shard.create_group(Timestamp(0), GroupSpec::new(g, c)).unwrap();
    }
    let mut wal = Vec::new();
    let _ = drain_to_wal(&mut shard, &mut wal, Timestamp(0));

    // LifecycleConflict & InvalidLifecycleState while split is Proposed.
    let _ = shard.begin_split(Timestamp(10), g_split, child, Bytes::from_static(b"split")).unwrap();
    assert_eq!(
        shard.begin_split(Timestamp(10), g_split, GroupId(99), Bytes::from_static(b"x")),
        Err(MultiError::LifecycleConflict(g_split))
    );
    assert_eq!(
        shard.begin_merge_drain(Timestamp(10), g_split, target),
        Err(MultiError::LifecycleConflict(g_split))
    );
    assert_eq!(
        shard.complete_split(
            Timestamp(10),
            Some(g_split),
            GroupSpec::new(child, Config::new(child.to_cluster_id(), NodeId(0), vec![NodeId(0)], [9; 32])),
            SplitInit::Fresh
        ),
        Err(MultiError::InvalidLifecycleState(g_split))
    );

    // fence_group on g_split aborts split with SplitAborted(Fenced) without fencing g_healthy.
    shard.fence_group(Timestamp(11), g_split).unwrap();
    let split_abort = drain_to_wal(&mut shard, &mut wal, Timestamp(11));
    assert!(split_abort.iter().any(|a| matches!(
        a,
        MultiAction::SplitAborted { parent, child: c, reason: DropReason::Fenced }
            if *parent == g_split && *c == child
    )));
    assert!(shard.group_stats(g_split).unwrap().fenced);
    assert!(!shard.group_stats(g_healthy).unwrap().fenced);

    // Merge conflict, invalid complete_merge_remove, and MergeAborted on fence_group.
    let _ = shard.propose(Timestamp(12), g_merge, Bytes::from_static(b"inflight")).unwrap();
    shard.begin_merge_drain(Timestamp(13), g_merge, target).unwrap();
    assert_eq!(
        shard.begin_merge_drain(Timestamp(13), g_merge, target),
        Err(MultiError::LifecycleConflict(g_merge))
    );
    assert_eq!(shard.complete_merge_remove(g_merge), Err(MultiError::InvalidLifecycleState(g_merge)));
    shard.fence_group(Timestamp(14), g_merge).unwrap();
    let merge_abort = drain_to_wal(&mut shard, &mut wal, Timestamp(14));
    assert!(merge_abort.iter().any(|a| matches!(
        a,
        MultiAction::MergeAborted { source, target: t } if *source == g_merge && *t == target
    )));

    // propose_leader_order works directly through MultiShard on a single-node group.
    let g_solo = GroupId(6);
    let solo_cfg = Config::new(g_solo.to_cluster_id(), NodeId(0), vec![NodeId(0)], [6; 32]);
    shard.create_group(Timestamp(15), GroupSpec::new(g_solo, solo_cfg)).unwrap();
    let _ = drain_to_wal(&mut shard, &mut wal, Timestamp(15));
    let _ = shard.propose_leader_order(Timestamp(16), g_solo, vec![NodeId(0)]).unwrap();
    let _ = drain_to_wal(&mut shard, &mut wal, Timestamp(16));
}

#[test]
fn split_ready_core_state_is_none_when_post_split_commits_emit_together() {
    let gid = GroupId(50);
    let child = GroupId(51);
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let order = vec![NodeId(1), NodeId(0), NodeId(2)];
    let mut nodes: Vec<MultiShard> =
        (0..3).map(|_| MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap()).collect();
    for (i, s) in nodes.iter_mut().enumerate() {
        let mut c = Config::new(gid.to_cluster_id(), NodeId(i as u32), members.clone(), [i as u8 + 1; 32]);
        c.leader_order = order.clone();
        s.create_group(Timestamp(0), GroupSpec::new(gid, c)).unwrap();
    }

    let mut net = VecDeque::<(usize, Bytes)>::new();
    let mut held_for_0 = Vec::<Bytes>::new();
    let pump = |nodes: &mut [MultiShard],
                net: &mut VecDeque<(usize, Bytes)>,
                held_for_0: &mut Vec<Bytes>,
                hold_0: bool|
     -> Vec<(usize, MultiAction)> {
        let mut seen = Vec::new();
        let mut out = Vec::new();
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
                                    if hold_0 && b.to == NodeId(0) && i != 0 {
                                        held_for_0.push(f.to_bytes());
                                    } else {
                                        net.push_back((b.to.0 as usize, f.to_bytes()));
                                    }
                                }
                            }
                            other => seen.push((i, other)),
                        }
                    }
                    for pid in pids {
                        s.handle_persisted(Timestamp(10), pid).unwrap();
                    }
                }
            }
            let Some((dst, bytes)) = net.pop_front() else {
                return seen;
            };
            nodes[dst].handle_message(Timestamp(10), bytes).unwrap();
        }
    };
    let _ = pump(&mut nodes, &mut net, &mut held_for_0, false);

    // Node 0 proposes begin_split (forwarded to leader 1) while inbound packets to node 0 are
    // held; leader 1 + node 2 decide Slot(0) and Slot(1).
    let _ = nodes[0].begin_split(Timestamp(10), gid, child, Bytes::from_static(b"SPLIT:skew")).unwrap();
    let _ = pump(&mut nodes, &mut net, &mut held_for_0, true);
    let _ = nodes[1].propose(Timestamp(11), gid, Bytes::from_static(b"post-split-slot1")).unwrap();
    let _ = pump(&mut nodes, &mut net, &mut held_for_0, true);

    // Deliver held packets to node 0 in reverse order (Slot(1) Decided before Slot(0) Decided)
    // so both slots emit together in one call, triggering `SplitReady { core_state: None }`.
    for bytes in held_for_0.drain(..).rev() {
        net.push_back((0, bytes));
    }
    let skew_seen = pump(&mut nodes, &mut net, &mut held_for_0, false);
    let ready = skew_seen.iter().find_map(|(i, a)| match a {
        MultiAction::SplitReady { parent, child: c, split_slot, core_state }
            if *i == 0 && *parent == gid && *c == child =>
        {
            Some((*split_slot, core_state.clone()))
        }
        _ => None,
    });
    assert!(
        matches!(ready, Some((Slot(0), None))),
        "expected SplitReady {{ split_slot: Slot(0), core_state: None }} when slot 1 emits together: {ready:?}"
    );
}

#[test]
fn turn_bounded_hot_group_isolation_and_multi_sim_features() {
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_ops_per_group_turn = 2;
    let mut shard = MultiShard::new(cfg).unwrap();
    for g in [GroupId(1), GroupId(2)] {
        let c = Config::new(g.to_cluster_id(), NodeId(0), vec![NodeId(0)], [g.0 as u8; 32]);
        shard.create_group(Timestamp(0), GroupSpec::new(g, c)).unwrap();
    }
    let mut wal = Vec::new();
    let _ = drain_to_wal(&mut shard, &mut wal, Timestamp(0));

    // Propose 4 times on hot GroupId(1) and 1 time on GroupId(2), then ack persists without polling commits.
    for i in 0..4u64 {
        let _ = shard.propose(Timestamp(10 + i), GroupId(1), Bytes::from(format!("hot-{i}"))).unwrap();
    }
    let _ = shard.propose(Timestamp(15), GroupId(2), Bytes::from_static(b"normal")).unwrap();

    // First poll_actions emits PersistBatch; ack it, then verify ONE poll_actions turn caps GroupId(1)
    // at `max_ops_per_group_turn` (2) while ALSO delivering GroupId(2)'s action in that same turn!
    let mut first = Vec::new();
    shard.poll_actions(&mut first);
    if let Some(MultiAction::Persist(pb)) = first.iter().find(|a| matches!(a, MultiAction::Persist(_))) {
        shard.handle_persisted(Timestamp(20), pb.id).unwrap();
    }
    let mut turn_one = Vec::new();
    shard.poll_actions(&mut turn_one);
    let g1_ops = turn_one
        .iter()
        .filter(|a| matches!(a, MultiAction::Commit { group, .. } | MultiAction::Committed { group, .. } if *group == GroupId(1)))
        .count();
    let g2_ops = turn_one
        .iter()
        .filter(|a| matches!(a, MultiAction::Commit { group, .. } | MultiAction::Committed { group, .. } if *group == GroupId(2)))
        .count();
    assert_eq!(g1_ops, 2, "hot group must be capped at max_ops_per_group_turn=2 in turn 1: {turn_one:?}");
    assert!(g2_ops >= 1, "co-located normal group must make progress in turn 1: {turn_one:?}");

    // Exercise MultiSim with hot_group + enable_split_merge + absent_node compaction/snapshots.
    for i in 0..seed_count(1) {
        let seed = 91 + i;
        let mut sim_cfg = MultiSimConfig::calm(seed);
        sim_cfg.nodes = 3;
        sim_cfg.shards_per_node = 2;
        sim_cfg.groups = 4;
        sim_cfg.straggler_retained_slots = 4;
        sim_cfg.hot_group = Some(GroupId(2));
        sim_cfg.enable_split_merge = true;
        sim_cfg.absent_node = Some(2);
        sim_cfg.fault_phase_ms = 2_000;
        sim_cfg.settle_phase_ms = 3_000;
        let report = MultiSim::new(sim_cfg).run().unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert!(report.compact_recommendations > 0, "seed {seed}: expected compact recommendations");
        assert!(
            report.snapshots_installed > 0,
            "seed {seed}: absent node must install peer snapshots after heal"
        );
        assert!(report.splits_completed >= 1, "seed {seed}: online split must complete in MultiSim");
        assert!(report.merges_completed >= 1, "seed {seed}: 3-phase merge must complete in MultiSim");
    }
}
