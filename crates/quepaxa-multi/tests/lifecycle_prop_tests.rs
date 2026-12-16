//! Property-based tests for `quepaxa-multi` Scheme-A persist atomicity, Split/Merge
//! lifecycles, and `SnapshotBudget` waiter deduplication (Gaps 7, 8, 9).

use bytes::Bytes;
use proptest::prelude::*;
use quepaxa::{Config, NodeId, Slot, Timestamp};
use quepaxa_multi::{
    BatchPersistId, GroupId, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId,
    SnapshotBudget, SnapshotBudgetConfig, SnapshotRequest, SplitInit,
};

fn group_spec(gid: u64, members: Vec<NodeId>) -> GroupSpec {
    let g = GroupId(gid);
    GroupSpec::new(g, Config::new(g.to_cluster_id(), NodeId(0), members, [(gid as u8).wrapping_add(1); 32]))
}

fn drain_persists(shard: &mut MultiShard, ts: u64) -> Vec<MultiAction> {
    let mut all = Vec::new();
    let mut buf = Vec::new();
    loop {
        buf.clear();
        shard.poll_actions(&mut buf);
        if buf.is_empty() {
            break;
        }
        for a in buf.drain(..) {
            if let MultiAction::Persist(b) = &a {
                shard.handle_persisted(Timestamp(ts), b.id).unwrap();
            }
            all.push(a);
        }
    }
    all
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Gap 7: Scheme-A strict per-group FIFO `handle_persisted` atomicity: acknowledging any
    /// later `BatchPersistId` before an earlier one sharing a live group returns
    /// `OutOfOrderPersist` without consuming the later batch, and subsequent in-order acks succeed.
    #[test]
    fn scheme_a_out_of_order_persist_is_atomic_and_non_destructive(
        n_groups in 1u64..=4,
        n_waves in 2usize..=5,
    ) {
        let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
        for g in 1..=n_groups {
            shard.create_group(Timestamp(0), group_spec(g, vec![NodeId(0)])).unwrap();
        }
        let _ = drain_persists(&mut shard, 1);

        let mut batch_ids: Vec<BatchPersistId> = Vec::new();
        let mut out = Vec::new();
        for w in 0..n_waves {
            for g in 1..=n_groups {
                shard
                    .propose(Timestamp(10 + w as u64), GroupId(g), Bytes::from(format!("v{w}-{g}")))
                    .unwrap();
            }
            out.clear();
            shard.poll_actions(&mut out);
            for a in out.drain(..) {
                if let MultiAction::Persist(b) = a {
                    batch_ids.push(b.id);
                }
            }
        }
        prop_assert!(batch_ids.len() >= 2);

        // Out-of-order completion of any later batch must fail without removing it.
        for &later in &batch_ids[1..] {
            let err = shard.handle_persisted(Timestamp(100), later);
            let is_ooo = matches!(err, Err(MultiError::OutOfOrderPersist { .. }));
            prop_assert!(is_ooo);
        }

        // Strict FIFO completion of all queued batches must still succeed cleanly.
        for (i, &bid) in batch_ids.iter().enumerate() {
            shard.handle_persisted(Timestamp(200 + i as u64), bid).unwrap();
        }
        let _ = drain_persists(&mut shard, 300);
        prop_assert!(shard.is_idle());
    }

    /// Gap 8: SplitMarker rejects mismatched child ids, and MergeDrain enforces freeze
    /// (`GroupMerging`), clean `cancel_merge`, and `complete_merge_remove` tombstoning.
    #[test]
    fn split_marker_validation_and_merge_drain_state_machine(
        parent_raw in 1u64..=10,
        child_raw in 11u64..=20,
        wrong_child_raw in 21u64..=30,
        cancel_first in any::<bool>(),
    ) {
        let (parent, child, wrong_child) = (GroupId(parent_raw), GroupId(child_raw), GroupId(wrong_child_raw));
        let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
        shard.create_group(Timestamp(0), group_spec(parent_raw, vec![NodeId(0)])).unwrap();
        let _ = drain_persists(&mut shard, 1);

        shard.begin_split(Timestamp(2), parent, child, Bytes::from_static(b"split")).unwrap();
        let actions = drain_persists(&mut shard, 3);
        let split_ready = actions
            .iter()
            .any(|a| matches!(a, MultiAction::SplitReady { parent: p, child: c, .. } if *p == parent && *c == child));
        prop_assert!(split_ready);

        let marker = shard.take_split_marker(parent, child).unwrap();
        // Wrong child spec must be rejected without mutating shard state.
        let wrong_res = shard.complete_split_with_marker(
            Timestamp(4),
            &marker,
            group_spec(wrong_child_raw, vec![NodeId(0)]),
            SplitInit::Fresh,
        );
        prop_assert_eq!(wrong_res, Err(MultiError::InvalidLifecycleState(parent)));
        prop_assert!(!shard.contains_group(wrong_child));

        // Matching child spec succeeds.
        shard
            .complete_split_with_marker(
                Timestamp(5),
                &marker,
                group_spec(child_raw, vec![NodeId(0)]),
                SplitInit::Fresh,
            )
            .unwrap();
        let _ = drain_persists(&mut shard, 6);
        prop_assert!(shard.contains_group(child));
        // Commit at least slot 0 on fresh child (as MergeFreeze does in production) so read_barrier resolves.
        shard.propose(Timestamp(6), child, Bytes::from_static(b"freeze")).unwrap();
        let _ = drain_persists(&mut shard, 6);

        // Merge child -> parent: proposals are rejected with GroupMerging while draining.
        shard.begin_merge_drain(Timestamp(7), child, parent).unwrap();
        prop_assert_eq!(
            shard.propose(Timestamp(8), child, Bytes::from_static(b"blocked")),
            Err(MultiError::GroupMerging(child))
        );
        if cancel_first {
            shard.cancel_merge(child).unwrap();
            let _ = drain_persists(&mut shard, 9);
            // Proposals are admitted again after cancel_merge.
            shard.propose(Timestamp(10), child, Bytes::from_static(b"resumed")).unwrap();
            let _ = drain_persists(&mut shard, 11);
            shard.begin_merge_drain(Timestamp(12), child, parent).unwrap();
        }
        let merge_evs = drain_persists(&mut shard, 13);
        let merge_ready = merge_evs
            .iter()
            .any(|a| matches!(a, MultiAction::MergeDrainReady { source, target, .. } if *source == child && *target == parent));
        prop_assert!(merge_ready);
        shard.complete_merge_remove(child).unwrap();
        prop_assert!(!shard.contains_group(child));
        // Permanent tombstone prevents recreating retired child.
        prop_assert_eq!(
            shard.create_group(Timestamp(14), group_spec(child_raw, vec![NodeId(0)])),
            Err(MultiError::Tombstoned(child))
        );
    }

    /// Gap 9: `SnapshotBudget` deduplicates `(group, peer)` waiters monotonically by `through`,
    /// enforces `max_waiters`, and conserves active count & bytes across `cancel_group_waiters`
    /// and `release`.
    #[test]
    fn snapshot_budget_waiter_dedup_cap_and_conservation(
        max_concurrent in 1usize..=3,
        max_bytes in 64u64..=512,
        max_waiters in 1usize..=6,
        ops in proptest::collection::vec((0u8..4, 1u64..=4, 1u32..=3, 1u64..=30, 16u64..=256), 1..40),
    ) {
        let mut budget = SnapshotBudget::new(
            SnapshotBudgetConfig::new(max_concurrent, max_bytes).with_max_waiters(max_waiters),
        );
        let mut active_permits = Vec::new();

        for (op, g, p, through, bytes) in ops {
            match op {
                0 | 1 => {
                    let req = SnapshotRequest {
                        group: GroupId(g),
                        peer: NodeId(p),
                        through: Slot(through),
                        estimated_bytes: bytes,
                    };
                    if let Some(permit) = budget.request(req) {
                        active_permits.push(permit);
                    }
                }
                2 => {
                    if !active_permits.is_empty() {
                        let idx = (through as usize) % active_permits.len();
                        let released = active_permits.swap_remove(idx);
                        active_permits.extend(budget.release(released.id));
                    }
                }
                _ => {
                    active_permits.extend(budget.cancel_group_waiters(GroupId(g)));
                }
            }
            prop_assert_eq!(budget.active_count(), active_permits.len());
            prop_assert!(budget.active_count() <= max_concurrent);
            prop_assert!(budget.queued_len() <= max_waiters);
            let sum_bytes: u64 = active_permits.iter().map(|p| p.reserved_bytes).sum();
            prop_assert_eq!(budget.inflight_bytes(), sum_bytes);
            if budget.active_count() > 1 {
                prop_assert!(budget.inflight_bytes() <= max_bytes);
            }
        }
        while let Some(p) = active_permits.pop() {
            active_permits.extend(budget.release(p.id));
        }
        prop_assert_eq!(budget.active_count(), 0);
        prop_assert_eq!(budget.inflight_bytes(), 0);
        prop_assert_eq!(budget.queued_len(), 0);
    }
}

#[test]
fn propose_batch_coalesces_per_group_and_enforces_backpressure() {
    let mut scfg = MultiShardConfig::new(ShardId(0), 1);
    scfg.max_group_outstanding_proposals = 3;
    let mut shard = MultiShard::new(scfg).unwrap();
    for raw in [1u64, 2] {
        let g = GroupId(raw);
        let cfg = Config::new(g.to_cluster_id(), NodeId(0), vec![NodeId(0)], [raw as u8 + 7; 32]);
        shard.create_group(Timestamp(0), GroupSpec::new(g, cfg)).unwrap();
    }
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    for a in out.drain(..) {
        if let MultiAction::Persist(b) = a {
            shard.handle_persisted(Timestamp(1), b.id).unwrap();
        }
    }
    shard.poll_actions(&mut out);
    out.clear();

    let res = shard.propose_batch(
        Timestamp(2),
        [
            (GroupId(1), Bytes::from_static(b"g1-a")),
            (GroupId(2), Bytes::from_static(b"g2-a")),
            (GroupId(1), Bytes::from_static(b"g1-b")),
            (GroupId(99), Bytes::from_static(b"missing")),
            (GroupId(1), Bytes::from_static(b"g1-c")),
            (GroupId(1), Bytes::from_static(b"g1-overflow")),
            (GroupId(2), Bytes::from_static(b"g2-b")),
        ],
    );
    assert!(res[0].is_ok());
    assert!(res[1].is_ok());
    assert!(res[2].is_ok());
    assert_eq!(res[3], Err(MultiError::UnknownGroup(GroupId(99))));
    assert!(res[4].is_ok());
    assert_eq!(res[5], Err(MultiError::GroupBusy(GroupId(1))));
    assert!(res[6].is_ok());

    let mut commits_g1 = Vec::new();
    let mut commits_g2 = Vec::new();
    for step in 0..4u64 {
        shard.poll_actions(&mut out);
        for a in out.drain(..) {
            match a {
                MultiAction::Persist(b) => shard.handle_persisted(Timestamp(3 + step), b.id).unwrap(),
                MultiAction::Commit { group: GroupId(1), entries, .. } => commits_g1.push(entries.len()),
                MultiAction::Commit { group: GroupId(2), entries, .. } => commits_g2.push(entries.len()),
                _ => {}
            }
        }
    }
    assert_eq!(commits_g1, vec![3]);
    assert_eq!(commits_g2, vec![2]);
    assert_eq!(shard.group_stats(GroupId(1)).unwrap().outstanding_proposals, 0);
    assert_eq!(shard.group_stats(GroupId(2)).unwrap().outstanding_proposals, 0);
}

#[test]
fn propose_batch_does_not_charge_replica_rejections_against_quota() {
    let mut scfg = MultiShardConfig::new(ShardId(0), 1);
    scfg.max_group_outstanding_proposals = 1;
    let mut shard = MultiShard::new(scfg).unwrap();
    let g = GroupId(1);
    let mut cfg = Config::new(g.to_cluster_id(), NodeId(0), vec![NodeId(0)], [9; 32]);
    cfg.max_batch_bytes = 64;
    shard.create_group(Timestamp(0), GroupSpec::new(g, cfg)).unwrap();

    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    for a in out.drain(..) {
        if let MultiAction::Persist(b) = a {
            shard.handle_persisted(Timestamp(1), b.id).unwrap();
        }
    }
    shard.poll_actions(&mut out);
    out.clear();

    // Oversized first payload is rejected by Replica (PayloadTooLarge) and must not consume the
    // single group proposal slot needed by the valid second payload.
    let res = shard
        .propose_batch(Timestamp(2), [(g, Bytes::from(vec![b'x'; 128])), (g, Bytes::from_static(b"ok"))]);
    assert_eq!(res[0], Err(MultiError::Replica(quepaxa::Error::PayloadTooLarge)));
    assert!(res[1].is_ok(), "valid payload after replica rejection must be admitted: {res:?}");
    assert_eq!(shard.metrics().group_busy_rejects, 0);
    assert_eq!(shard.group_stats(g).unwrap().outstanding_proposals, 1);
}
