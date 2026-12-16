//! Targeted audit regression tests for `quepaxa-multi` M2 deliverables (Scheme A,
//! lifecycle hardening, `remove_group` drops, persist batch byte caps, and `SnapshotBudget` bounds).

use bytes::Bytes;
use quepaxa::{Config, DropReason, Frame, NodeId, PersistId, Replica, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId, SnapshotBudget,
    SnapshotBudgetConfig, SnapshotRequest, SplitInit, shard_for_group,
};

fn group_on_shard(shard_id: ShardId, num_shards: usize, start: u64) -> GroupId {
    for id in start..start.saturating_add(10_000) {
        if shard_for_group(GroupId(id), num_shards) == shard_id.0 as usize {
            return GroupId(id);
        }
    }
    panic!("no group mapped to {shard_id:?} among {num_shards} shards");
}

fn spec(gid: GroupId, members: Vec<NodeId>, me: NodeId) -> GroupSpec {
    let cfg = Config::new(gid.to_cluster_id(), me, members, [(gid.0 as u8).wrapping_add(11); 32]);
    GroupSpec::new(gid, cfg)
}

fn drain_all(shard: &mut MultiShard, now: Timestamp) -> Vec<MultiAction> {
    let mut all = Vec::new();
    let mut buf = Vec::new();
    for _ in 0..10_000 {
        buf.clear();
        shard.poll_actions(&mut buf);
        if buf.is_empty() {
            return all;
        }
        let mut pids = Vec::new();
        for a in buf.drain(..) {
            if let MultiAction::Persist(ref pb) = a {
                pids.push(pb.id);
            }
            all.push(a);
        }
        for pid in pids {
            shard.handle_persisted(now, pid).unwrap();
        }
    }
    panic!("drain_all did not settle within 10_000 iterations");
}

#[test]
fn scheme_a_out_of_order_is_atomic_and_recover_rejects_empty_durable() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g1 = GroupId(1);
    let g2 = GroupId(2);
    let empty: Vec<Bytes> = Vec::new();
    assert!(matches!(
        shard.recover_group(Timestamp(0), spec(g1, vec![NodeId(0)], NodeId(0)), empty),
        Err(MultiError::Replica(quepaxa::Error::InvalidConfig(_)))
    ));

    shard.create_group(Timestamp(0), spec(g1, vec![NodeId(0), NodeId(1)], NodeId(0))).unwrap();
    shard.create_group(Timestamp(0), spec(g2, vec![NodeId(0), NodeId(1)], NodeId(0))).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let b0 = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };
    shard.handle_persisted(Timestamp(1), b0).unwrap();
    out.clear();
    shard.poll_actions(&mut out);

    // Stage two sequential proposals on g1 and one on g2 across two persist batches.
    let _ = shard.propose(Timestamp(2), g1, Bytes::from_static(b"p1")).unwrap();
    out.clear();
    shard.poll_actions(&mut out);
    let b1 = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };

    let _ = shard.propose(Timestamp(3), g1, Bytes::from_static(b"p2")).unwrap();
    let _ = shard.propose(Timestamp(3), g2, Bytes::from_static(b"q1")).unwrap();
    out.clear();
    shard.poll_actions(&mut out);
    let b2 = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };

    // Out-of-order b2 must reject with OutOfOrderPersist for g1 WITHOUT consuming b2,
    // WITHOUT advancing g2, and WITHOUT releasing b2's gated sends.
    assert_eq!(
        shard.handle_persisted(Timestamp(4), b2),
        Err(MultiError::OutOfOrderPersist { group: g1, expected: PersistId(1), got: PersistId(2) })
    );
    out.clear();
    shard.poll_actions(&mut out);
    assert!(
        !out.iter().any(|a| matches!(a, MultiAction::SendBatch(_))),
        "out-of-order error must not release gated sends"
    );

    // Completing b1 then b2 in FIFO order succeeds for both g1 and g2 and releases gated sends.
    shard.handle_persisted(Timestamp(5), b1).unwrap();
    shard.handle_persisted(Timestamp(6), b2).unwrap();
    let after = drain_all(&mut shard, Timestamp(7));
    assert!(after.iter().any(|a| matches!(a, MultiAction::SendBatch(_))));

    // Recovering g1 from durable records starts at PersistId(0) cleanly.
    let mut r =
        Replica::bootstrap(spec(GroupId(99), vec![NodeId(0)], NodeId(0)).config, Timestamp(0)).unwrap();
    let mut ra = Vec::new();
    r.poll_actions(&mut ra);
    let quepaxa::Action::Persist { records, .. } = ra.remove(0) else { panic!("expected Persist") };
    let durable: Vec<Bytes> = records.into_iter().map(Frame::into_bytes).collect();
    let mut shard2 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    shard2.recover_group(Timestamp(1), spec(GroupId(99), vec![NodeId(0)], NodeId(0)), durable).unwrap();
    let _ = drain_all(&mut shard2, Timestamp(2));
    assert!(shard2.is_idle());
}

#[test]
fn multi_group_batch_continues_around_removed_and_fenced_groups_and_same_group_two_entries() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let (g1, g2, g3) = (GroupId(1), GroupId(2), GroupId(3));
    for g in [g1, g2, g3] {
        shard.create_group(Timestamp(0), spec(g, vec![NodeId(0)], NodeId(0))).unwrap();
    }
    let _ = drain_all(&mut shard, Timestamp(0));

    // Two sequential proposes on g1 before polling produces two Persist entries for g1 in one batch.
    let _ = shard.propose(Timestamp(1), g1, Bytes::from_static(b"a")).unwrap();
    let _ = shard.propose(Timestamp(1), g1, Bytes::from_static(b"b")).unwrap();
    let _ = shard.propose(Timestamp(1), g2, Bytes::from_static(b"c")).unwrap();
    let _ = shard.propose(Timestamp(1), g3, Bytes::from_static(b"d")).unwrap();

    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let bid = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };

    // Fence g2 and remove g3 while batch is in flight; g1 must still complete cleanly.
    shard.fence_group(Timestamp(2), g2).unwrap();
    shard.remove_group(g3).unwrap();
    shard.handle_persisted(Timestamp(3), bid).unwrap();
    let _ = drain_all(&mut shard, Timestamp(4));
    assert_eq!(shard.group_emitted_index(g1), Some(2));
}

#[test]
fn cancel_split_rejects_proposed_and_cross_shard_marker_completes_split() {
    let mut shard0 = MultiShard::new(MultiShardConfig::new(ShardId(0), 2)).unwrap();
    let mut shard1 = MultiShard::new(MultiShardConfig::new(ShardId(1), 2)).unwrap();
    let parent = group_on_shard(ShardId(0), 2, 1);
    let child = group_on_shard(ShardId(1), 2, 1);

    shard0.create_group(Timestamp(0), spec(parent, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = drain_all(&mut shard0, Timestamp(0));

    // Proposed split cannot be cancelled; take_split_marker also rejects Proposed.
    let _ = shard0.begin_split(Timestamp(1), parent, child, Bytes::from_static(b"split")).unwrap();
    assert_eq!(shard0.cancel_split(parent), Err(MultiError::InvalidLifecycleState(parent)));
    assert_eq!(shard0.take_split_marker(parent, child), Err(MultiError::InvalidLifecycleState(parent)));

    // Barrier commits -> SplitState::Ready.
    let actions = drain_all(&mut shard0, Timestamp(2));
    assert!(actions.iter().any(
        |a| matches!(a, MultiAction::SplitReady { parent: p, child: c, .. } if *p == parent && *c == child)
    ));

    // Wrong child rejected; matching child yields SplitMarker and clears parent split state.
    assert_eq!(
        shard0.take_split_marker(parent, GroupId(child.0 + 999)),
        Err(MultiError::InvalidLifecycleState(parent))
    );
    let marker = shard0.take_split_marker(parent, child).unwrap();
    assert_eq!((marker.parent(), marker.child()), (parent, child));
    assert!(marker.core_state().is_some());
    assert_eq!(shard0.take_split_marker(parent, child), Err(MultiError::InvalidLifecycleState(parent)));

    // Mismatched child_spec.id rejected by complete_split_with_marker.
    let wrong_child = group_on_shard(ShardId(1), 2, child.0 + 1);
    assert_eq!(
        shard1.complete_split_with_marker(
            Timestamp(3),
            &marker,
            spec(wrong_child, vec![NodeId(0)], NodeId(0)),
            SplitInit::Fresh
        ),
        Err(MultiError::InvalidLifecycleState(parent))
    );

    // Cross-shard child creation succeeds via marker without calling cancel_split.
    shard1
        .complete_split_with_marker(
            Timestamp(3),
            &marker,
            spec(child, vec![NodeId(0)], NodeId(0)),
            SplitInit::FromCoreState {
                through: marker.split_slot(),
                core_state: marker.core_state().cloned().unwrap(),
            },
        )
        .unwrap();
    let _ = drain_all(&mut shard1, Timestamp(4));
    assert!(shard1.contains_group(child));

    // cancel_split still allows clearing Ready or None.
    let child2 = group_on_shard(ShardId(1), 2, child.0 + 1);
    let _ = shard0.begin_split(Timestamp(5), parent, child2, Bytes::from_static(b"split2")).unwrap();
    let _ = drain_all(&mut shard0, Timestamp(6));
    shard0.cancel_split(parent).unwrap();
    shard0.cancel_split(parent).unwrap();
}

#[test]
fn merge_drain_validates_target_and_whole_group_freeze_barrier() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 2)).unwrap();
    let g_src = group_on_shard(ShardId(0), 2, 1);
    let g_tgt = group_on_shard(ShardId(0), 2, g_src.0 + 1);
    let g_fenced = group_on_shard(ShardId(0), 2, g_tgt.0 + 1);
    let g_merging = group_on_shard(ShardId(0), 2, g_fenced.0 + 1);
    let g_missing_local = group_on_shard(ShardId(0), 2, g_merging.0 + 1);
    let g_tomb = group_on_shard(ShardId(0), 2, g_missing_local.0 + 1);
    let g_remote = group_on_shard(ShardId(1), 2, 1);

    for g in [g_src, g_tgt, g_fenced, g_merging] {
        shard.create_group(Timestamp(0), spec(g, vec![NodeId(0)], NodeId(0))).unwrap();
    }
    shard.tombstone_group(g_tomb);
    let _ = drain_all(&mut shard, Timestamp(0));

    shard.fence_group(Timestamp(1), g_fenced).unwrap();
    shard.begin_merge_drain(Timestamp(1), g_merging, g_tgt).unwrap();

    assert_eq!(shard.begin_merge_drain(Timestamp(2), g_src, g_src), Err(MultiError::SelfMerge));
    assert_eq!(shard.begin_merge_drain(Timestamp(2), g_src, g_tomb), Err(MultiError::Tombstoned(g_tomb)));
    assert_eq!(
        shard.begin_merge_drain(Timestamp(2), g_src, g_missing_local),
        Err(MultiError::UnknownGroup(g_missing_local))
    );
    assert_eq!(shard.begin_merge_drain(Timestamp(2), g_src, g_fenced), Err(MultiError::Fenced));
    assert_eq!(
        shard.begin_merge_drain(Timestamp(2), g_src, g_merging),
        Err(MultiError::GroupMerging(g_merging))
    );

    // Remote-shard target is valid without being in local slots; whole-group freeze blocks all
    // proposal APIs on source.
    shard.begin_merge_drain(Timestamp(3), g_src, g_remote).unwrap();
    assert_eq!(
        shard.propose(Timestamp(4), g_src, Bytes::from_static(b"p")),
        Err(MultiError::GroupMerging(g_src))
    );
    assert_eq!(
        shard.propose_reconfiguration(Timestamp(4), g_src, vec![NodeId(0)], vec![NodeId(0)]),
        Err(MultiError::GroupMerging(g_src))
    );
    assert_eq!(
        shard.propose_leader_order(Timestamp(4), g_src, vec![NodeId(0)]),
        Err(MultiError::GroupMerging(g_src))
    );
}

#[test]
fn remove_group_emits_dropped_for_inflight_proposals_and_reads() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g = GroupId(10);
    shard.create_group(Timestamp(0), spec(g, vec![NodeId(0), NodeId(1)], NodeId(0))).unwrap();
    let _ = drain_all(&mut shard, Timestamp(0));

    let p1 = shard.propose(Timestamp(1), g, Bytes::from_static(b"x")).unwrap();
    let r1 = shard.read_barrier(Timestamp(1), g).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);

    shard.remove_group(g).unwrap();
    assert!(!shard.is_idle());
    out.clear();
    shard.poll_actions(&mut out);
    assert!(out.contains(&MultiAction::Dropped { group: g, id: p1, reason: DropReason::Fenced }));
    assert!(out.contains(&MultiAction::Dropped { group: g, id: r1, reason: DropReason::Fenced }));
}

#[test]
fn persist_batch_splits_at_max_persist_batch_bytes_and_snapshot_budget_dedups_and_bounds() {
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_persist_batch_bytes = 64;
    let mut shard = MultiShard::new(cfg).unwrap();
    let (g1, g2, g3) = (GroupId(1), GroupId(2), GroupId(3));
    for g in [g1, g2, g3] {
        shard.create_group(Timestamp(0), spec(g, vec![NodeId(0)], NodeId(0))).unwrap();
    }
    let _ = drain_all(&mut shard, Timestamp(0));

    let payload = Bytes::from(vec![0xABu8; 40]);
    let _ = shard.propose(Timestamp(1), g1, payload.clone()).unwrap();
    let _ = shard.propose(Timestamp(1), g2, payload.clone()).unwrap();
    let _ = shard.propose(Timestamp(1), g3, payload).unwrap();

    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let batches: Vec<_> = out
        .iter()
        .filter_map(|a| match a {
            MultiAction::Persist(pb) => Some(pb),
            _ => None,
        })
        .collect();
    assert!(batches.len() >= 2, "expected multiple split PersistBatches, got {}", batches.len());
    assert!(batches.iter().all(|b| !b.groups.is_empty()));
    for b in batches {
        shard.handle_persisted(Timestamp(2), b.id).unwrap();
    }
    let _ = drain_all(&mut shard, Timestamp(3));
    assert!(shard.is_idle());

    // SnapshotBudget deduplication by (group, peer) and max_waiters bound.
    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig::new(1, 100).with_max_waiters(2));
    let active = budget
        .request(SnapshotRequest {
            group: GroupId(1),
            peer: NodeId(1),
            through: Slot(1),
            estimated_bytes: 50,
        })
        .unwrap();

    // Duplicate (GroupId(2), NodeId(1)) updates through/bytes in place without growing queued_len.
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(2),
                peer: NodeId(1),
                through: Slot(5),
                estimated_bytes: 20,
            })
            .is_none()
    );
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(2),
                peer: NodeId(1),
                through: Slot(9),
                estimated_bytes: 30,
            })
            .is_none()
    );
    assert_eq!(budget.queued_len(), 1);

    // Distinct peer fills queue to max_waiters = 2; 3rd distinct waiter is dropped.
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(2),
                peer: NodeId(2),
                through: Slot(4),
                estimated_bytes: 10,
            })
            .is_none()
    );
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(3),
                peer: NodeId(1),
                through: Slot(4),
                estimated_bytes: 10,
            })
            .is_none()
    );
    assert_eq!(budget.queued_len(), 2);

    let woken = budget.release(active.id);
    assert_eq!(woken.len(), 1);
    assert_eq!((woken[0].group, woken[0].peer, woken[0].through), (GroupId(2), NodeId(1), Slot(9)));
}

#[test]
fn mixed_batch_with_first_entry_in_order_and_second_out_of_order_leaves_both_untouched() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g1 = GroupId(1);
    let g2 = GroupId(2);

    // Bootstrap durable bytes for g1 (2-node) so recover_group emits PersistId(0) with gated
    // peer-probe `then` sends.
    let g1_spec = spec(g1, vec![NodeId(0), NodeId(1)], NodeId(0));
    let mut g1_boot = Replica::bootstrap(g1_spec.config.clone(), Timestamp(0)).unwrap();
    let mut ra = Vec::new();
    g1_boot.poll_actions(&mut ra);
    let quepaxa::Action::Persist { records, .. } = ra.remove(0) else { panic!("expected Persist") };
    let g1_durable: Vec<Bytes> = records.into_iter().map(Frame::into_bytes).collect();

    // Hold g2's PersistId(0) batch un-acked, then stage g1 PersistId(0) + g2 PersistId(1) in one batch.
    shard.create_group(Timestamp(0), spec(g2, vec![NodeId(0)], NodeId(0))).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let b_g2_init = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };

    shard.recover_group(Timestamp(1), g1_spec, g1_durable).unwrap();
    let _ = shard.propose(Timestamp(1), g2, Bytes::from_static(b"v2")).unwrap();
    out.clear();
    shard.poll_actions(&mut out);
    let b_mixed = match &out[0] {
        MultiAction::Persist(pb) => {
            assert_eq!(
                pb.groups.iter().map(|gp| (gp.group, gp.persist_id)).collect::<Vec<_>>(),
                vec![(g1, PersistId(0)), (g2, PersistId(1))]
            );
            pb.id
        }
        other => panic!("expected mixed PersistBatch, got {other:?}"),
    };

    // Entry 1 (g1) is in-order, entry 2 (g2) is out-of-order: must reject atomically, leave
    // b_mixed unconsumed, and leave g1 un-acked without releasing its gated sends.
    assert_eq!(
        shard.handle_persisted(Timestamp(2), b_mixed),
        Err(MultiError::OutOfOrderPersist { group: g2, expected: PersistId(0), got: PersistId(1) })
    );
    out.clear();
    shard.poll_actions(&mut out);
    assert!(
        !out.iter().any(|a| matches!(a, MultiAction::SendBatch(_))),
        "failed mixed batch must not release entry 1's gated sends"
    );

    // Completing g2's earlier PersistId(0) batch allows re-submitting b_mixed to commit both.
    shard.handle_persisted(Timestamp(3), b_g2_init).unwrap();
    shard.handle_persisted(Timestamp(4), b_mixed).unwrap();
    let after = drain_all(&mut shard, Timestamp(5));
    assert!(after.iter().any(|a| matches!(a, MultiAction::SendBatch(_))));
    assert_eq!(shard.group_emitted_index(g2), Some(1));
}
