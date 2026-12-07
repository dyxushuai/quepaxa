use alloc::vec;
use quepaxa::{NodeId, Slot};

use crate::{
    GroupId, RouteTarget, Router, SnapshotBudget, SnapshotBudgetConfig, SnapshotRequest, WindowCoordinator,
    balanced_leader_order, shard_for, shard_for_group,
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
    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig { max_concurrent: 2, max_inflight_bytes: 100 });
    let b0 = 50u64;
    let b1 = 60u64;
    let b2 = u64::from(kani::any::<u8>());
    kani::assume(b0 + b2 <= 100);

    let p0 = budget.request(SnapshotRequest {
        group: GroupId(1),
        peer: NodeId(1),
        through: Slot(1),
        estimated_bytes: b0,
    });
    assert!(p0.is_some());
    if let Some(p0) = p0 {
        assert!(p0.reserved_bytes == b0);
    }
    assert!(budget.active_count() == 1);
    assert!(budget.inflight_bytes() == b0);
    assert!(budget.queued_len() == 0);

    // Oversized head p1 queues despite free concurrency slot (1 < 2).
    let p1 = budget.request(SnapshotRequest {
        group: GroupId(2),
        peer: NodeId(2),
        through: Slot(2),
        estimated_bytes: b1,
    });
    assert!(p1.is_none());
    // Small tail p2 fits both concurrency and byte limits (b0 + b2 <= 100), so it must queue
    // behind p1 rather than bypassing FIFO order.
    let p2 = budget.request(SnapshotRequest {
        group: GroupId(3),
        peer: NodeId(3),
        through: Slot(3),
        estimated_bytes: b2,
    });
    assert!(p2.is_none());
    assert!(budget.active_count() == 1);
    assert!(budget.inflight_bytes() == b0);
    assert!(budget.queued_len() == 2);
    // Note: SnapshotBudget::release (BTreeMap::remove) causes CBMC 6.11 to OOM during SSA
    // conversion, so post-release drain_waiters admission is covered by unit tests instead.
}

#[kani::proof]
#[kani::unwind(4)]
fn snapshot_budget_cancel_group_waiters_only_clears_target_group() {
    let g_cancel = GroupId(1);
    let g_keep = GroupId(2);
    let b0: u64 = kani::any();
    let b1: u64 = kani::any();
    let b2: u64 = kani::any();
    let b3: u64 = kani::any();

    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig { max_concurrent: 1, max_inflight_bytes: 100 });
    let p0 = budget.request(SnapshotRequest {
        group: g_cancel,
        peer: NodeId(1),
        through: Slot(1),
        estimated_bytes: b0,
    });
    assert!(p0.is_some());
    assert!(
        budget
            .request(SnapshotRequest {
                group: g_cancel,
                peer: NodeId(2),
                through: Slot(2),
                estimated_bytes: b1,
            })
            .is_none()
    );
    assert!(
        budget
            .request(SnapshotRequest {
                group: g_keep,
                peer: NodeId(3),
                through: Slot(3),
                estimated_bytes: b2,
            })
            .is_none()
    );
    assert!(
        budget
            .request(SnapshotRequest {
                group: g_cancel,
                peer: NodeId(4),
                through: Slot(4),
                estimated_bytes: b3,
            })
            .is_none()
    );
    assert!(budget.queued_len() == 3);

    // Cancelling waiters for g_cancel keeps its active permit and g_keep's queued waiter.
    budget.cancel_group_waiters(g_cancel);
    assert!(budget.active_count() == 1);
    assert!(budget.inflight_bytes() == b0);
    assert!(budget.queued_len() == 1);

    // Cancelling an absent group is a no-op.
    budget.cancel_group_waiters(GroupId(99));
    assert!(budget.active_count() == 1);
    assert!(budget.inflight_bytes() == b0);
    assert!(budget.queued_len() == 1);
    // Note: SnapshotBudget::release (BTreeMap::remove) causes CBMC 6.11 to OOM during SSA
    // conversion, so release-side accounting is covered by unit tests instead.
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

    // Router::register does not reject tombstones (MultiShard::register_group checks
    // is_tombstoned first), and Router::lookup triggers 16-byte memcmp requiring unwind(17).
    // Verify register never clears tombstones on either the exact wire_cid or rotated other_cid.
    router.register(gid, wire_cid);
    assert!(router.is_tombstoned(gid, wire_cid));
    assert!(router.is_tombstoned(gid, other_cid));
}

#[kani::proof]
#[kani::unwind(3)]
fn balanced_leader_order_is_deterministic_permutation() {
    let g = u64::from(kani::any::<u8>() & 0x01);
    let group = GroupId(g);
    let n0 = NodeId(u32::from(kani::any::<u8>() & 0x03));
    let n1 = NodeId(u32::from(kani::any::<u8>() & 0x03));
    let len: u8 = kani::any();
    kani::assume(len <= 2);

    match len {
        0 => assert!(balanced_leader_order(group, &[]).is_empty()),
        1 => assert!(balanced_leader_order(group, &[n0]) == vec![n0]),
        _ => {
            let out = balanced_leader_order(group, &[n0, n1]);
            assert!(out.len() == 2);
            let (lo, hi) = if n0 <= n1 { (n0, n1) } else { (n1, n0) };
            let shift = (g as usize) % 2;
            if shift == 0 {
                assert!(out == vec![lo, hi]);
            } else {
                assert!(out == vec![hi, lo]);
            }
        }
    }
}
