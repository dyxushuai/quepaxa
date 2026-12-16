//! Integration tests for `quepaxa-multi` covering FR-M1 through FR-M14 and model fingerprints.

use bytes::Bytes;
use quepaxa::{Config, DropReason, NodeId, Replica, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupPriority, GroupRole, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig,
    ShardId, SnapshotBudget, SnapshotBudgetConfig, SnapshotRequest, SplitInit, balanced_leader_order,
    shard_for, shard_for_group,
};

const MS: u64 = 1_000_000;

fn spec_for(shard_id: ShardId, num_shards: usize, start: u64, members: &[NodeId], me: NodeId) -> GroupSpec {
    let mut id = start;
    while shard_for_group(GroupId(id), num_shards) != shard_id.0 as usize {
        id += 1;
    }
    let gid = GroupId(id);
    let cfg = Config::new(gid.to_cluster_id(), me, members.to_vec(), [(id as u8).wrapping_add(1); 32]);
    GroupSpec::new(gid, cfg)
}

fn drain_all_persists(shard: &mut MultiShard, now: Timestamp) -> Vec<MultiAction> {
    let mut all = Vec::new();
    let mut batch = Vec::new();
    loop {
        batch.clear();
        shard.poll_actions(&mut batch);
        if batch.is_empty() {
            break;
        }
        let mut persist_ids = Vec::new();
        for action in batch.drain(..) {
            if let MultiAction::Persist(ref pb) = action {
                persist_ids.push(pb.id);
            }
            all.push(action);
        }
        for pid in persist_ids {
            shard.handle_persisted(now, pid).unwrap();
        }
    }
    all
}

#[test]
fn routing_tombstones_and_unknown_messages() {
    let cfg = MultiShardConfig::new(ShardId(0), 4);
    let mut shard = MultiShard::new(cfg).unwrap();
    let spec = spec_for(ShardId(0), 4, 1, &[NodeId(0), NodeId(1), NodeId(2)], NodeId(0));
    let gid = spec.id;
    let mut custom_cfg = spec.config.clone();
    custom_cfg.leader_order = vec![NodeId(2), NodeId(0), NodeId(1)];
    assert_eq!(shard_for(custom_cfg.cluster_id, 4), shard_for_group(gid, 4));
    shard.create_group(Timestamp(0), GroupSpec::new(gid, custom_cfg.clone())).unwrap();

    // Malformed packet increments malformed_packets without error.
    shard.handle_message(Timestamp(1), Bytes::from_static(b"bad")).unwrap();
    assert_eq!(shard.metrics().malformed_packets, 1);

    // Unknown group packet emits UnknownGroupMessage.
    let unknown_spec = spec_for(ShardId(0), 4, gid.0 + 1, &[NodeId(0), NodeId(1), NodeId(2)], NodeId(1));
    let mut r_unknown = Replica::bootstrap(unknown_spec.config, Timestamp(0)).unwrap();
    let mut r_actions = Vec::new();
    r_unknown.poll_actions(&mut r_actions);
    let quepaxa::Action::Persist { id, .. } = r_actions.remove(0) else { panic!("expected Persist") };
    r_unknown.handle(Timestamp(0), quepaxa::Input::Persisted(id)).unwrap();
    r_unknown.poll_actions(&mut r_actions);
    let _ = r_unknown.propose(Timestamp(1), Bytes::from_static(b"hi")).unwrap();
    r_unknown.poll_actions(&mut r_actions);
    let msg_bytes = r_actions
        .into_iter()
        .find_map(|a| if let quepaxa::Action::Send(o) = a { Some(o.frame.into_bytes()) } else { None })
        .unwrap();
    shard.handle_message(Timestamp(2), msg_bytes).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    assert!(out.iter().any(|a| matches!(a, MultiAction::UnknownGroupMessage { .. })));

    // Remove group -> tombstone drop and resurrection prevention.
    shard.remove_group(gid).unwrap();
    assert_eq!(
        shard.create_group(Timestamp(3), GroupSpec::new(gid, custom_cfg)),
        Err(MultiError::Tombstoned(gid))
    );
    let mut peer_cfg = spec.config;
    peer_cfg.id = NodeId(1);
    peer_cfg.leader_order = vec![NodeId(2), NodeId(0), NodeId(1)];
    let mut r_peer = Replica::bootstrap(peer_cfg, Timestamp(0)).unwrap();
    let mut pa = Vec::new();
    r_peer.poll_actions(&mut pa);
    let quepaxa::Action::Persist { id, .. } = pa.remove(0) else { panic!("expected Persist") };
    r_peer.handle(Timestamp(0), quepaxa::Input::Persisted(id)).unwrap();
    r_peer.poll_actions(&mut pa);
    let _ = r_peer.read_barrier(Timestamp(1)).unwrap();
    r_peer.poll_actions(&mut pa);
    let tomb_msg = pa
        .into_iter()
        .find_map(|a| if let quepaxa::Action::Send(o) = a { Some(o.frame.into_bytes()) } else { None })
        .unwrap();
    shard.handle_message(Timestamp(4), tomb_msg).unwrap();
    assert_eq!(shard.metrics().tombstone_drops, 1);
}

#[test]
fn idle_quiescence_across_many_groups_and_out_of_order_persists() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    for id in 0..1000u64 {
        let mut cfg = Config::new(GroupId(id).to_cluster_id(), NodeId(0), vec![NodeId(0)], [7; 32]);
        cfg.max_batch_bytes = 256;
        cfg.max_message_bytes = 2048;
        shard.create_group(Timestamp(0), GroupSpec::new(GroupId(id), cfg)).unwrap();
    }
    assert!(!shard.is_idle());
    let actions = drain_all_persists(&mut shard, Timestamp(1));
    assert!(actions.iter().any(|a| matches!(a, MultiAction::Persist(pb) if pb.groups.len() == 1000)));
    assert!(shard.is_idle());
    assert_eq!(shard.next_deadline(), None);

    // Strict per-group FIFO persist acks (Scheme A): out-of-order completion must fail with
    // OutOfOrderPersist without consuming `b2` or releasing `b2`'s gated work.
    let g0 = GroupId(0);
    let _ = shard.propose(Timestamp(10), g0, Bytes::from_static(b"a")).unwrap();
    let mut a1 = Vec::new();
    shard.poll_actions(&mut a1);
    let b1 = match &a1[0] {
        MultiAction::Persist(pb) => (pb.id, pb.groups[0].persist_id),
        other => panic!("expected Persist, got {other:?}"),
    };
    let _ = shard.propose(Timestamp(11), g0, Bytes::from_static(b"b")).unwrap();
    let mut a2 = Vec::new();
    shard.poll_actions(&mut a2);
    let b2 = match &a2[0] {
        MultiAction::Persist(pb) => (pb.id, pb.groups[0].persist_id),
        other => panic!("expected Persist, got {other:?}"),
    };
    assert_eq!(
        shard.handle_persisted(Timestamp(12), b2.0),
        Err(MultiError::OutOfOrderPersist { group: g0, expected: b1.1, got: b2.1 })
    );
    // Completing b1 first then b2 in strict FIFO order succeeds and leaves the shard idle.
    shard.handle_persisted(Timestamp(13), b1.0).unwrap();
    shard.handle_persisted(Timestamp(14), b2.0).unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(15));
    assert!(shard.is_idle());
}

#[test]
fn priority_outbound_backpressure_and_straggler_detection() {
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_group_outstanding_proposals = 2;
    cfg.max_shard_outstanding_proposals = 3;
    cfg.straggler_retained_slots = 2;
    cfg.straggler_cooldown_ns = 100;
    let mut shard = MultiShard::new(cfg).unwrap();

    let mut hi_spec = spec_for(ShardId(0), 1, 1, &[NodeId(0), NodeId(1), NodeId(2)], NodeId(0));
    hi_spec.priority = GroupPriority::High;
    let mut lo_spec = spec_for(ShardId(0), 1, 2, &[NodeId(0), NodeId(1), NodeId(2)], NodeId(0));
    lo_spec.priority = GroupPriority::Normal;
    let hi = hi_spec.id;
    let lo = lo_spec.id;
    shard.create_group(Timestamp(0), hi_spec).unwrap();
    shard.create_group(Timestamp(0), lo_spec).unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(0));

    let _ = shard.propose(Timestamp(10), lo, Bytes::from_static(b"n1")).unwrap();
    let _ = shard.propose(Timestamp(10), lo, Bytes::from_static(b"n2")).unwrap();
    assert_eq!(shard.propose(Timestamp(10), lo, Bytes::from_static(b"n3")), Err(MultiError::GroupBusy(lo)));
    // High priority still admits even when shard normal cap is stressed.
    let _ = shard.propose(Timestamp(10), hi, Bytes::from_static(b"h1")).unwrap();
    let g_strag = GroupId(99);
    let scfg = Config::new(g_strag.to_cluster_id(), NodeId(0), vec![NodeId(0)], [3; 32]);
    shard.create_group(Timestamp(10), GroupSpec::new(g_strag, scfg.clone())).unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(10));
    assert_eq!(
        shard.propose(Timestamp(10), g_strag, Bytes::from_static(b"busy")),
        Err(MultiError::ShardBusy)
    );
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let send_priorities: Vec<bool> = out
        .iter()
        .filter_map(|a| match a {
            MultiAction::SendBatch(b) => Some(b.high_priority),
            _ => None,
        })
        .collect();
    assert!(
        send_priorities.windows(2).all(|w| w[0] >= w[1]),
        "High must precede Normal: {send_priorities:?}"
    );

    // Single-node straggler recommendation + compaction reset.
    let mut strag_cfg = MultiShardConfig::new(ShardId(0), 1);
    strag_cfg.straggler_retained_slots = 2;
    strag_cfg.straggler_cooldown_ns = 1;
    let mut strag_shard = MultiShard::new(strag_cfg).unwrap();
    strag_shard.create_group(Timestamp(20), GroupSpec::new(g_strag, scfg)).unwrap();
    assert_eq!(strag_shard.group_core_state(g_strag), None);
    let _ = drain_all_persists(&mut strag_shard, Timestamp(20));
    for i in 0..3u64 {
        let _ = strag_shard.propose(Timestamp(30 + i), g_strag, Bytes::from_static(b"x")).unwrap();
        let actions = drain_all_persists(&mut strag_shard, Timestamp(30 + i));
        let recs: Vec<_> = actions
            .iter()
            .filter(|a| matches!(a, MultiAction::RecommendCompact { group, .. } if *group == g_strag))
            .collect();
        if !recs.is_empty() {
            assert_eq!(recs.len(), 1, "at most one RecommendCompact within cooldown window");
            let before_bytes = strag_shard.group_stats(g_strag).unwrap().durable_bytes_since_compact;
            let (through, cs) = strag_shard.group_core_state(g_strag).unwrap();
            assert_eq!(strag_shard.group_emitted_index(g_strag), Some(through.0 + 1));
            strag_shard.compact_group(Timestamp(35), g_strag, through, cs).unwrap();
            let _ = drain_all_persists(&mut strag_shard, Timestamp(35));
            let after_bytes = strag_shard.group_stats(g_strag).unwrap().durable_bytes_since_compact;
            assert!(
                after_bytes < before_bytes,
                "expected compaction to shrink durable bytes: {before_bytes} -> {after_bytes}"
            );
            assert_eq!(strag_shard.group_replica_metrics(g_strag).unwrap().retained_slots, 0);
            return;
        }
    }
    panic!("expected RecommendCompact for straggler group");
}

#[test]
fn host_readiness_accessors_reconfig_and_fence_group() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g1 = GroupId(10);
    let g2 = GroupId(11);
    shard
        .create_group(
            Timestamp(0),
            GroupSpec::new(g1, Config::new(g1.to_cluster_id(), NodeId(0), vec![NodeId(0)], [1; 32])),
        )
        .unwrap();
    shard
        .create_group(
            Timestamp(0),
            GroupSpec::new(g2, Config::new(g2.to_cluster_id(), NodeId(0), vec![NodeId(0)], [2; 32])),
        )
        .unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(1));

    let wire = shard.group_wire_cluster_id(g1).unwrap();
    assert_eq!(shard.route_cluster(wire), quepaxa_multi::RouteTarget::Known(g1));
    assert_eq!(shard.group_members(g1).unwrap().len(), 1);
    assert_eq!(shard.group_replica_metrics(g1).unwrap().epoch, 0);

    let _ = shard.propose_leader_order(Timestamp(2), g1, vec![NodeId(0)]).unwrap();
    let _ = shard
        .propose_reconfiguration(Timestamp(3), g2, vec![NodeId(0), NodeId(1)], vec![NodeId(0), NodeId(1)])
        .unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(4));

    // fence_group isolates g1 while leaving g2 healthy.
    shard.fence_group(Timestamp(5), g1).unwrap();
    assert!(shard.group_stats(g1).unwrap().fenced);
    assert!(!shard.group_stats(g2).unwrap().fenced);
    assert_eq!(shard.propose(Timestamp(6), g1, Bytes::from_static(b"x")), Err(MultiError::Fenced));
    let _ = shard.propose(Timestamp(6), g2, Bytes::from_static(b"ok")).unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(7));
    assert_eq!(shard.group_emitted_index(g2), Some(2));
}

#[test]
fn split_and_merge_lifecycle_and_snapshot_budget() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let parent = GroupId(10);
    let child = GroupId(11);
    let target = GroupId(12);
    let p_cfg = Config::new(parent.to_cluster_id(), NodeId(0), vec![NodeId(0)], [4; 32]);
    let t_cfg = Config::new(target.to_cluster_id(), NodeId(0), vec![NodeId(0)], [5; 32]);
    shard.create_group(Timestamp(0), GroupSpec::new(parent, p_cfg)).unwrap();
    shard.create_group(Timestamp(0), GroupSpec::new(target, t_cfg)).unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(0));

    let _ = shard.begin_split(Timestamp(10), parent, child, Bytes::from_static(b"split-cmd")).unwrap();
    let actions = drain_all_persists(&mut shard, Timestamp(11));
    let (split_slot, core_state) = actions
        .iter()
        .find_map(|a| match a {
            MultiAction::SplitReady { parent: p, child: c, split_slot, core_state }
                if *p == parent && *c == child =>
            {
                Some((*split_slot, core_state.clone()))
            }
            _ => None,
        })
        .expect("SplitReady expected");
    assert!(core_state.is_some());
    let child_cfg = Config::new(child.to_cluster_id(), NodeId(0), vec![NodeId(0)], [6; 32]);
    let marker = shard.take_split_marker(parent, child).unwrap();
    shard
        .complete_split_with_marker(
            Timestamp(12),
            &marker,
            GroupSpec::new(child, child_cfg),
            SplitInit::FromCoreState { through: split_slot, core_state: core_state.unwrap() },
        )
        .unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(12));
    assert!(shard.contains_group(child));

    // Three-phase merge on `child` -> `target`.
    let _ = shard.propose(Timestamp(20), child, Bytes::from_static(b"inflight")).unwrap();
    shard.begin_merge_drain(Timestamp(21), child, target).unwrap();
    assert_eq!(
        shard.propose(Timestamp(22), child, Bytes::from_static(b"late")),
        Err(MultiError::GroupMerging(child))
    );
    let merge_actions = drain_all_persists(&mut shard, Timestamp(23));
    assert!(
        merge_actions.iter().any(|a| matches!(a, MultiAction::MergeDrainReady { source, target: t, .. } if *source == child && *t == target))
    );
    shard.complete_merge_remove(child).unwrap();
    assert!(!shard.contains_group(child));

    // SnapshotBudget FIFO throttling.
    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig::new(1, 100));
    let p1 = budget
        .request(SnapshotRequest {
            group: GroupId(1),
            peer: NodeId(1),
            through: Slot(5),
            estimated_bytes: 60,
        })
        .unwrap();
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(2),
                peer: NodeId(1),
                through: Slot(6),
                estimated_bytes: 50
            })
            .is_none()
    );
    let woken = budget.release(p1.id);
    assert_eq!(woken.len(), 1);
    assert_eq!(woken[0].group, GroupId(2));
}

#[test]
fn observer_throttling_and_window_rebalance_and_leader_order() {
    let order = balanced_leader_order(GroupId(1), &[NodeId(3), NodeId(1), NodeId(2)]);
    assert_eq!(order, vec![NodeId(2), NodeId(3), NodeId(1)]);

    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_observer_polls_per_tick = 1;
    cfg.observer_poll_backoff_ns = 10 * MS;
    let mut shard = MultiShard::new(cfg).unwrap();

    for id in 0..3u64 {
        let mut c = Config::new(GroupId(id).to_cluster_id(), NodeId(9), vec![NodeId(0), NodeId(1)], [9; 32]);
        c.follow_interval = Some(core::time::Duration::from_millis(16));
        let mut s = GroupSpec::new(GroupId(id), c);
        s.role = GroupRole::Observer;
        shard.create_group(Timestamp(0), s).unwrap();
    }
    let _ = drain_all_persists(&mut shard, Timestamp(0));
    let dl = shard.next_deadline().unwrap();
    shard.handle_timeout(dl.after(16 * MS)).unwrap();
    assert!(shard.metrics().observer_polls_deferred >= 1);
    assert!(shard.next_deadline().is_some_and(|next| next > dl.after(16 * MS)));

    // Window rebalancing saturates cleanly to 1 when budget <= active_groups.
    shard.note_peer_rtt(Timestamp(100 * MS), NodeId(1), 5 * MS);
    shard.rebalance_in_flight_slots(1);
    assert_eq!(shard.metrics().window_budget_saturated, 1);

    // StorageFailed fences affected groups cleanly and drops pending proposals.
    let g_fail = GroupId(50);
    let c = Config::new(g_fail.to_cluster_id(), NodeId(0), vec![NodeId(0)], [8; 32]);
    shard.create_group(Timestamp(200 * MS), GroupSpec::new(g_fail, c)).unwrap();
    let _ = shard.propose(Timestamp(200 * MS), g_fail, Bytes::from_static(b"pending")).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let bid = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };
    shard.handle_storage_failed(Timestamp(201 * MS), bid).unwrap();
    out.clear();
    shard.poll_actions(&mut out);
    assert!(out.iter().any(
        |a| matches!(a, MultiAction::Dropped { group, reason: DropReason::Fenced, .. } if *group == g_fail)
    ));
    assert!(shard.group_stats(g_fail).unwrap().fenced);
}

#[test]
fn snapshot_budget_oversized_request_when_idle_wakes_waiters() {
    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig::new(2, 100));
    let t_cold = budget
        .request(SnapshotRequest {
            group: GroupId(0),
            peer: NodeId(1),
            through: Slot(1),
            estimated_bytes: 250,
        })
        .expect("oversized request must be admitted when budget is idle");
    assert!(budget.release(t_cold.id).is_empty());

    let t1 = budget
        .request(SnapshotRequest {
            group: GroupId(1),
            peer: NodeId(1),
            through: Slot(1),
            estimated_bytes: 60,
        })
        .expect("first small request admitted");
    let oversized =
        SnapshotRequest { group: GroupId(2), peer: NodeId(1), through: Slot(2), estimated_bytes: 200 };
    let small_tail =
        SnapshotRequest { group: GroupId(3), peer: NodeId(1), through: Slot(3), estimated_bytes: 30 };
    assert!(budget.request(oversized).is_none());
    assert!(budget.request(small_tail).is_none());
    assert_eq!(budget.queued_len(), 2);

    let admitted_big = budget.release(t1.id);
    assert_eq!(admitted_big.len(), 1);
    assert_eq!(admitted_big[0].group, GroupId(2));
    assert_eq!(budget.inflight_bytes(), 200);
    assert_eq!(budget.queued_len(), 1);

    let admitted_tail = budget.release(admitted_big[0].id);
    assert_eq!(admitted_tail.len(), 1);
    assert_eq!(admitted_tail[0].group, GroupId(3));
    assert_eq!(budget.inflight_bytes(), 30);
    assert!(budget.release(admitted_tail[0].id).is_empty());
    assert_eq!(budget.active_count(), 0);
    assert_eq!(budget.inflight_bytes(), 0);
}

#[cfg(quepaxa_model)]
#[test]
fn model_fingerprint_is_deterministic_and_sensitive() {
    let make = || {
        let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
        let gid = GroupId(7);
        let cfg = Config::new(gid.to_cluster_id(), NodeId(0), vec![NodeId(0)], [5; 32]);
        shard.create_group(Timestamp(0), GroupSpec::new(gid, cfg)).unwrap();
        shard
    };
    let mut s1 = make();
    let mut s2 = make();
    assert_eq!(s1.fingerprint(), s2.fingerprint());
    assert_eq!(s1.metrics().fingerprint(), s2.metrics().fingerprint());
    let _ = drain_all_persists(&mut s1, Timestamp(1));
    assert_ne!(s1.fingerprint(), s2.fingerprint());
    let _ = drain_all_persists(&mut s2, Timestamp(1));
    assert_eq!(s1.fingerprint(), s2.fingerprint());
}

#[test]
fn remove_group_during_split_and_merge_emits_terminal_aborts() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    for raw in [1u64, 2, 3] {
        let g = GroupId(raw);
        let cfg = Config::new(g.to_cluster_id(), NodeId(0), vec![NodeId(0), NodeId(1)], [raw as u8; 32]);
        shard.create_group(Timestamp(0), GroupSpec::new(g, cfg)).unwrap();
    }
    let _ = drain_all_persists(&mut shard, Timestamp(1));

    // Group 1 starts a split (Proposed), then is removed before commit -> must emit SplitAborted.
    shard.begin_split(Timestamp(2), GroupId(1), GroupId(10), Bytes::from_static(b"split")).unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(3));
    shard.remove_group(GroupId(1)).unwrap();
    let mut split_out = Vec::new();
    shard.poll_actions(&mut split_out);
    assert!(
        split_out.iter().any(|a| matches!(
            a,
            MultiAction::SplitAborted { parent, child, .. } if *parent == GroupId(1) && *child == GroupId(10)
        )),
        "remove_group during Proposed split must emit SplitAborted: {split_out:?}"
    );

    // Group 2 starts a merge drain toward Group 3, then is removed -> must emit MergeAborted.
    shard.begin_merge_drain(Timestamp(4), GroupId(2), GroupId(3)).unwrap();
    let _ = drain_all_persists(&mut shard, Timestamp(5));
    shard.remove_group(GroupId(2)).unwrap();

    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    assert!(
        out.iter().any(|a| matches!(
            a,
            MultiAction::MergeAborted { source, target } if *source == GroupId(2) && *target == GroupId(3)
        )),
        "remove_group during active merge must emit MergeAborted: {out:?}"
    );
    assert_eq!(shard.metrics().splits_aborted, 1);
    assert_eq!(shard.metrics().merges_aborted, 1);
}
