use alloc::vec;
use bytes::Bytes;
use quepaxa::{NodeId, ProposalId, Slot};

use crate::{
    GroupId, MergeState, RouteTarget, Router, SnapshotBudget, SnapshotBudgetConfig, SnapshotRequest,
    SplitState, WindowCoordinator, balanced_leader_order, shard_for, shard_for_group,
};

#[kani::proof]
#[kani::unwind(4)]
fn window_coordinator_bounds_and_conservation() {
    assert!(WindowCoordinator::allocate(&[], 5) == (vec![], false));

    let g1 = GroupId(kani::any());
    let g2 = GroupId(kani::any());
    let w1: u64 = kani::any();
    let w2: u64 = kani::any();
    let m1: u32 = kani::any();
    let m2: u32 = kani::any();
    kani::assume(w1 <= 8 && w2 <= 8 && m1 <= 4 && m2 <= 4);

    let sat_budget: u32 = kani::any();
    kani::assume(sat_budget <= 2);
    let (sat_allocs, sat) = WindowCoordinator::allocate(&[(g1, w1, m1), (g2, w2, m2)], sat_budget);
    assert!(sat);
    assert!(sat_allocs == vec![(g1, 1), (g2, 1)]);

    let single_budget: u32 = kani::any();
    kani::assume((2..=8).contains(&single_budget));
    let (one_alloc, one_sat) = WindowCoordinator::allocate(&[(g1, w1, m1)], single_budget);
    assert!(!one_sat);
    assert!(one_alloc.len() == 1);
    let expected = single_budget.min(m1.max(1));
    assert!(one_alloc[0] == (g1, expected));
    assert!(one_alloc[0].1 >= 1 && one_alloc[0].1 <= m1.max(1));
    assert!(one_alloc[0].1 <= single_budget);
}

#[kani::proof]
#[kani::unwind(2)]
fn shard_for_ignores_leader_order_bits() {
    let raw_id: u8 = kani::any();
    kani::assume(raw_id < 8);
    let gid = GroupId(u64::from(raw_id));
    let mut wire_cid = gid.to_cluster_id();
    let tail: [u8; 8] = kani::any();
    wire_cid[8..16].copy_from_slice(&tail);

    assert!(shard_for(wire_cid, 1) == 0);
    assert!(shard_for_group(gid, 1) == 0);

    let s3 = shard_for_group(gid, 3);
    assert!(s3 < 3);
    assert!(shard_for(wire_cid, 3) == s3);

    let s4 = shard_for_group(gid, 4);
    assert!(s4 < 4);
    assert!(shard_for(wire_cid, 4) == s4);
}

#[kani::proof]
#[kani::unwind(3)]
fn snapshot_budget_single_request_bounds() {
    let max_concurrent: usize = kani::any();
    kani::assume(max_concurrent <= 1);
    let max_inflight_bytes: u64 = kani::any();
    let bytes: u64 = kani::any();

    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig { max_concurrent, max_inflight_bytes });
    let req =
        SnapshotRequest { group: GroupId(1), peer: NodeId(1), through: Slot(1), estimated_bytes: bytes };

    let permit = budget.request(req);
    assert!(budget.active_count() <= max_concurrent);
    if max_concurrent == 0 {
        assert!(permit.is_none());
        assert!(budget.active_count() == 0);
        assert!(budget.inflight_bytes() == 0);
        assert!(budget.queued_len() == 1);
    } else {
        let granted = permit.expect("idle budget with max_concurrent=1 must admit");
        assert!(granted.reserved_bytes == bytes);
        assert!(budget.active_count() == 1);
        assert!(budget.inflight_bytes() == bytes);
        assert!(budget.queued_len() == 0);
    }
}

#[kani::proof]
#[kani::unwind(3)]
fn snapshot_budget_fifo_non_bypass() {
    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig { max_concurrent: 1, max_inflight_bytes: 100 });
    let b0: u64 = kani::any();
    let b1: u64 = kani::any();
    let b2: u64 = kani::any();

    let p0 = budget.request(SnapshotRequest {
        group: GroupId(1),
        peer: NodeId(1),
        through: Slot(1),
        estimated_bytes: b0,
    });
    assert!(p0.is_some());
    assert!(budget.active_count() == 1);
    assert!(budget.inflight_bytes() == b0);

    let p1 = budget.request(SnapshotRequest {
        group: GroupId(2),
        peer: NodeId(2),
        through: Slot(2),
        estimated_bytes: b1,
    });
    let p2 = budget.request(SnapshotRequest {
        group: GroupId(3),
        peer: NodeId(3),
        through: Slot(3),
        estimated_bytes: b2,
    });
    assert!(p1.is_none());
    assert!(p2.is_none());
    assert!(budget.active_count() == 1);
    assert!(budget.queued_len() == 2);
}

#[kani::proof]
#[kani::unwind(3)]
fn router_retire_sets_permanent_tombstone() {
    let gid = GroupId(kani::any());
    let mut wire_cid = gid.to_cluster_id();
    let mut other_cid = gid.to_cluster_id();
    let tail_wire: [u8; 8] = kani::any();
    let tail_other: [u8; 8] = kani::any();
    wire_cid[8..16].copy_from_slice(&tail_wire);
    other_cid[8..16].copy_from_slice(&tail_other);

    let mut router = Router::new();
    assert!(router.is_empty());
    assert!(router.lookup(wire_cid) == RouteTarget::Unknown);
    assert!(!router.is_tombstoned(gid, wire_cid));

    router.retire(gid, wire_cid);
    assert!(router.is_empty());
    assert!(router.is_tombstoned(gid, wire_cid));
    assert!(router.is_tombstoned(gid, other_cid));
}

#[kani::proof]
#[kani::unwind(4)]
fn split_and_merge_state_invariants() {
    let parent = GroupId(kani::any());
    let child = GroupId(kani::any());
    let target = GroupId(kani::any());
    let barrier_id = ProposalId(kani::any());
    let split_slot = Slot(kani::any());
    let barrier_slot = Slot(kani::any());

    let proposed = SplitState::Proposed { child, barrier_id };
    let ready = SplitState::Ready { child, split_slot, core_state: Some(Bytes::from_static(b"cs")) };
    assert!(proposed != ready);
    match ready {
        SplitState::Ready { child: c, split_slot: s, core_state } => {
            assert!(c == child && s == split_slot && core_state.is_some());
        }
        SplitState::Proposed { .. } => unreachable!(),
    }

    let m1 = MergeState::DrainingProposals { target };
    let m2 = MergeState::DrainingBarrier { target, barrier_id };
    let m3 = MergeState::DrainReady { target, barrier_slot };
    assert!(m1 != m2 && m2 != m3 && m1 != m3);

    assert!(balanced_leader_order(child, &[]).is_empty());
    let single = vec![NodeId(kani::any())];
    assert!(balanced_leader_order(parent, &single) == single);
}
