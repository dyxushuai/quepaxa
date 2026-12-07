//! Property-based tests for `quepaxa-multi` coordinator primitives.

use proptest::prelude::*;
use quepaxa::{NodeId, Slot};
use quepaxa_multi::{
    GroupId, RouteTarget, Router, SnapshotBudget, SnapshotBudgetConfig, SnapshotRequest, WindowCoordinator,
    balanced_leader_order, shard_for, shard_for_group,
};

proptest! {
    #[test]
    fn window_coordinator_bounds_and_conservation(
        entries in proptest::collection::vec((any::<u64>(), 0u64..=1000, 0u32..=32), 1..=16),
        budget in 0u32..=64,
    ) {
        assert_eq!(WindowCoordinator::allocate(&[], 5), (Vec::new(), false));

        let active: Vec<(GroupId, u64, u32)> =
            entries.into_iter().map(|(g, w, m)| (GroupId(g), w, m)).collect();
        let (allocs, saturated) = WindowCoordinator::allocate(&active, budget);
        prop_assert_eq!(allocs.len(), active.len());

        if budget == 0 || (active.len() as u32) >= budget {
            prop_assert!(saturated);
            for ((g, _, _), (ag, aw)) in active.iter().zip(allocs.iter()) {
                prop_assert_eq!(ag, g);
                prop_assert_eq!(*aw, 1);
            }
        } else {
            prop_assert!(!saturated);
            let mut total: u64 = 0;
            let mut max_sum: u64 = 0;
            for ((g, _, m), (ag, aw)) in active.iter().zip(allocs.iter()) {
                let bound = (*m).max(1);
                prop_assert_eq!(ag, g);
                prop_assert!(*aw >= 1 && *aw <= bound);
                total += u64::from(*aw);
                max_sum += u64::from(bound);
            }
            prop_assert!(total <= u64::from(budget));
            prop_assert_eq!(total, u64::from(budget).min(max_sum));
        }
    }

    #[test]
    fn shard_for_ignores_leader_order_bits(
        raw_id in any::<u64>(),
        tail in any::<[u8; 8]>(),
        shards in 1usize..=64,
    ) {
        let gid = GroupId(raw_id);
        let mut wire_cid = gid.to_cluster_id();
        wire_cid[8..16].copy_from_slice(&tail);

        prop_assert_eq!(shard_for(wire_cid, 1), 0);
        prop_assert_eq!(shard_for_group(gid, 1), 0);

        let expected = shard_for_group(gid, shards);
        prop_assert!(expected < shards);
        prop_assert_eq!(shard_for(wire_cid, shards), expected);
    }

    #[test]
    fn snapshot_budget_single_request_bounds_and_release(
        max_concurrent in 0usize..=8,
        max_inflight_bytes in any::<u64>(),
        bytes in any::<u64>(),
    ) {
        let mut budget = SnapshotBudget::new(SnapshotBudgetConfig { max_concurrent, max_inflight_bytes });
        let req = SnapshotRequest {
            group: GroupId(1),
            peer: NodeId(1),
            through: Slot(1),
            estimated_bytes: bytes,
        };

        let permit = budget.request(req);
        prop_assert!(budget.active_count() <= max_concurrent);
        if max_concurrent == 0 {
            prop_assert!(permit.is_none());
            prop_assert_eq!(budget.active_count(), 0);
            prop_assert_eq!(budget.inflight_bytes(), 0);
            prop_assert_eq!(budget.queued_len(), 1);
        } else {
            let granted = permit.expect("idle budget with max_concurrent >= 1 must admit");
            prop_assert_eq!(granted.reserved_bytes, bytes);
            prop_assert_eq!(budget.active_count(), 1);
            prop_assert_eq!(budget.inflight_bytes(), bytes);
            prop_assert_eq!(budget.queued_len(), 0);

            let drained = budget.release(granted.id);
            prop_assert!(drained.is_empty());
            prop_assert_eq!(budget.active_count(), 0);
            prop_assert_eq!(budget.inflight_bytes(), 0);
            prop_assert_eq!(budget.queued_len(), 0);
        }
    }

    #[test]
    fn snapshot_budget_fifo_non_bypass_and_release_drain(
        (b0, b1, b2) in (1u64..=50).prop_flat_map(|b0| (Just(b0), (101 - b0)..=100, 0u64..=(100 - b0))),
    ) {
        let mut budget =
            SnapshotBudget::new(SnapshotBudgetConfig { max_concurrent: 2, max_inflight_bytes: 100 });

        let p0 = budget
            .request(SnapshotRequest {
                group: GroupId(1),
                peer: NodeId(1),
                through: Slot(1),
                estimated_bytes: b0,
            })
            .expect("first permit granted");
        prop_assert_eq!(p0.reserved_bytes, b0);
        prop_assert_eq!(budget.active_count(), 1);
        prop_assert_eq!(budget.inflight_bytes(), b0);
        prop_assert_eq!(budget.queued_len(), 0);

        // Oversized head p1 queues despite free concurrency slot (1 < 2).
        let p1 = budget.request(SnapshotRequest {
            group: GroupId(2),
            peer: NodeId(2),
            through: Slot(2),
            estimated_bytes: b1,
        });
        prop_assert!(p1.is_none());

        // Small tail p2 fits both concurrency and byte limits (b0 + b2 <= 100), so it must queue
        // behind p1 rather than bypassing FIFO order.
        let p2 = budget.request(SnapshotRequest {
            group: GroupId(3),
            peer: NodeId(3),
            through: Slot(3),
            estimated_bytes: b2,
        });
        prop_assert!(p2.is_none());
        prop_assert_eq!(budget.active_count(), 1);
        prop_assert_eq!(budget.inflight_bytes(), b0);
        prop_assert_eq!(budget.queued_len(), 2);

        // Releasing p0 drains waiters in strict FIFO order.
        let drained = budget.release(p0.id);
        prop_assert!(!drained.is_empty());
        prop_assert_eq!(drained[0].group, GroupId(2));
        prop_assert_eq!(drained[0].reserved_bytes, b1);

        if b1 + b2 <= 100 {
            prop_assert_eq!(drained.len(), 2);
            prop_assert_eq!(drained[1].group, GroupId(3));
            prop_assert_eq!(drained[1].reserved_bytes, b2);
            prop_assert_eq!(budget.active_count(), 2);
            prop_assert_eq!(budget.inflight_bytes(), b1 + b2);
            prop_assert_eq!(budget.queued_len(), 0);
        } else {
            prop_assert_eq!(drained.len(), 1);
            prop_assert_eq!(budget.active_count(), 1);
            prop_assert_eq!(budget.inflight_bytes(), b1);
            prop_assert_eq!(budget.queued_len(), 1);
        }

        for permit in drained {
            let tail = budget.release(permit.id);
            for extra in tail {
                let _ = budget.release(extra.id);
            }
        }
        prop_assert_eq!(budget.active_count(), 0);
        prop_assert_eq!(budget.inflight_bytes(), 0);
        prop_assert_eq!(budget.queued_len(), 0);
    }

    #[test]
    fn snapshot_budget_cancel_group_waiters_and_release(
        b0 in any::<u64>(),
        b1 in any::<u64>(),
        b2 in any::<u64>(),
        b3 in any::<u64>(),
    ) {
        let g_cancel = GroupId(1);
        let g_keep = GroupId(2);
        let mut budget =
            SnapshotBudget::new(SnapshotBudgetConfig { max_concurrent: 1, max_inflight_bytes: 100 });

        let p0 = budget
            .request(SnapshotRequest {
                group: g_cancel,
                peer: NodeId(1),
                through: Slot(1),
                estimated_bytes: b0,
            })
            .expect("first permit granted on idle budget");
        let r1 = budget.request(SnapshotRequest {
            group: g_cancel,
            peer: NodeId(2),
            through: Slot(2),
            estimated_bytes: b1,
        });
        prop_assert!(r1.is_none());
        let r2 = budget.request(SnapshotRequest {
            group: g_keep,
            peer: NodeId(3),
            through: Slot(3),
            estimated_bytes: b2,
        });
        prop_assert!(r2.is_none());
        let r3 = budget.request(SnapshotRequest {
            group: g_cancel,
            peer: NodeId(4),
            through: Slot(4),
            estimated_bytes: b3,
        });
        prop_assert!(r3.is_none());
        prop_assert_eq!(budget.queued_len(), 3);

        // Cancelling waiters for g_cancel keeps its active permit and g_keep's queued waiter.
        budget.cancel_group_waiters(g_cancel);
        prop_assert_eq!(budget.active_count(), 1);
        prop_assert_eq!(budget.inflight_bytes(), b0);
        prop_assert_eq!(budget.queued_len(), 1);

        // Cancelling an absent group is a no-op.
        budget.cancel_group_waiters(GroupId(99));
        prop_assert_eq!(budget.active_count(), 1);
        prop_assert_eq!(budget.inflight_bytes(), b0);
        prop_assert_eq!(budget.queued_len(), 1);

        // Releasing active p0 admits g_keep directly (even when b2 exceeds max_inflight_bytes).
        let drained = budget.release(p0.id);
        prop_assert_eq!(drained.len(), 1);
        prop_assert_eq!(drained[0].group, g_keep);
        prop_assert_eq!(drained[0].reserved_bytes, b2);
        prop_assert_eq!(budget.active_count(), 1);
        prop_assert_eq!(budget.inflight_bytes(), b2);
        prop_assert_eq!(budget.queued_len(), 0);
    }

    #[test]
    fn router_retire_sets_permanent_tombstone(
        raw_id in any::<u64>(),
        tail_wire in any::<[u8; 8]>(),
        tail_other in any::<[u8; 8]>(),
    ) {
        let gid = GroupId(raw_id);
        let mut wire_cid = gid.to_cluster_id();
        let mut other_cid = gid.to_cluster_id();
        wire_cid[8..16].copy_from_slice(&tail_wire);
        other_cid[8..16].copy_from_slice(&tail_other);

        let mut router = Router::new();
        prop_assert!(router.is_empty());
        prop_assert_eq!(router.lookup(wire_cid), RouteTarget::Unknown);
        prop_assert!(!router.is_tombstoned(gid, wire_cid));

        router.retire(gid, wire_cid);
        prop_assert!(router.is_empty());
        prop_assert_eq!(router.lookup(wire_cid), RouteTarget::Tombstone);
        prop_assert_eq!(router.lookup(other_cid), RouteTarget::Tombstone);
        prop_assert!(router.is_tombstoned(gid, wire_cid));
        prop_assert!(router.is_tombstoned(gid, other_cid));

        router.register(gid, wire_cid);
        prop_assert!(router.is_tombstoned(gid, wire_cid));
        prop_assert!(router.is_tombstoned(gid, other_cid));
    }

    #[test]
    fn balanced_leader_order_is_deterministic_permutation(
        raw_id in any::<u64>(),
        raw_nodes in proptest::collection::vec(any::<u32>(), 0..=16),
    ) {
        let group = GroupId(raw_id);
        let members: Vec<NodeId> = raw_nodes.into_iter().map(NodeId).collect();
        let order = balanced_leader_order(group, &members);
        prop_assert_eq!(order.len(), members.len());

        let mut reversed = members.clone();
        reversed.reverse();
        prop_assert_eq!(&balanced_leader_order(group, &reversed), &order);

        if members.is_empty() {
            prop_assert!(order.is_empty());
        } else {
            let mut expected = members;
            expected.sort_unstable();
            let shift = (group.0 as usize) % expected.len();
            expected.rotate_left(shift);
            prop_assert_eq!(order, expected);
        }
    }
}
