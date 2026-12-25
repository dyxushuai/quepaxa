//! Wave 4A regression tests for `quepaxa-multi` (P2 #12, #13, #14, #15).

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use quepaxa::{Config, DropReason, NodeId, Timestamp};
use quepaxa_multi::{
    GroupId, GroupRole, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId,
};

fn cfg_for(id: u32, members: &[u32], group: GroupId) -> Config {
    let mut cfg = Config::new(
        group.to_cluster_id(),
        NodeId(id),
        members.iter().copied().map(NodeId).collect(),
        [(id + 1) as u8; 32],
    );
    cfg.follow_interval = Some(Duration::from_millis(50));
    cfg
}

fn drive_persists(shard: &mut MultiShard, now: &mut u64) -> Vec<MultiAction> {
    let mut all = Vec::new();
    let mut buf = Vec::new();
    for _ in 0..16 {
        buf.clear();
        shard.poll_actions(&mut buf);
        if buf.is_empty() {
            break;
        }
        for a in buf.drain(..) {
            if let MultiAction::Persist(ref b) = a {
                *now += 1;
                shard.handle_persisted(Timestamp(*now), b.id).unwrap();
            }
            all.push(a);
        }
    }
    all
}

#[test]
fn p2_12_fencing_or_removing_ready_split_emits_split_aborted() {
    let mut scfg = MultiShardConfig::new(ShardId(0), 1);
    scfg.max_ops_per_group_turn = 128;
    let mut shard = MultiShard::new(scfg.clone()).unwrap();
    let parent = GroupId(1);
    let child = GroupId(2);
    shard.create_group(Timestamp(0), GroupSpec::new(parent, cfg_for(0, &[0], parent))).unwrap();
    let mut now = 1u64;
    drive_persists(&mut shard, &mut now);

    shard.begin_split(Timestamp(now + 1), parent, child, Bytes::from_static(b"split")).unwrap();
    let acts = drive_persists(&mut shard, &mut now);
    assert!(acts.iter().any(
        |a| matches!(a, MultiAction::SplitReady { parent: p, child: c, .. } if *p == parent && *c == child)
    ));

    // Fencing a group in SplitState::Ready must emit SplitAborted and increment splits_aborted.
    shard.fence_group(Timestamp(now + 2), parent).unwrap();
    let mut after = Vec::new();
    shard.poll_actions(&mut after);
    assert!(
        after.iter().any(|a| matches!(
            a,
            MultiAction::SplitAborted { parent: p, child: c, reason: DropReason::Fenced }
                if *p == parent && *c == child
        )),
        "fencing SplitState::Ready must emit SplitAborted, got: {after:?}"
    );
    assert_eq!(shard.metrics().splits_aborted, 1);

    // Removing a group in SplitState::Ready must also emit SplitAborted.
    let mut shard2 = MultiShard::new(scfg).unwrap();
    shard2.create_group(Timestamp(0), GroupSpec::new(parent, cfg_for(0, &[0], parent))).unwrap();
    let mut now2 = 1u64;
    drive_persists(&mut shard2, &mut now2);
    shard2.begin_split(Timestamp(now2 + 1), parent, child, Bytes::from_static(b"split")).unwrap();
    drive_persists(&mut shard2, &mut now2);
    shard2.remove_group(parent).unwrap();
    let mut after2 = Vec::new();
    shard2.poll_actions(&mut after2);
    assert!(
        after2.iter().any(|a| matches!(
            a,
            MultiAction::SplitAborted { parent: p, child: c, reason: DropReason::Fenced }
                if *p == parent && *c == child
        )),
        "remove_group on SplitState::Ready must emit SplitAborted, got: {after2:?}"
    );
}

#[test]
fn p2_13_deferred_observer_polls_do_not_starve_higher_group_ids() {
    let mut scfg = MultiShardConfig::new(ShardId(0), 1);
    scfg.max_observer_polls_per_tick = 1;
    scfg.observer_poll_backoff_ns = 50_000_000; // 50ms == follow_interval
    let mut shard = MultiShard::new(scfg).unwrap();

    // Node 9 is an observer outside [0, 1, 2] for all 4 groups.
    for g in 1..=4u64 {
        let gid = GroupId(g);
        let mut cfg = cfg_for(9, &[0, 1, 2], gid);
        // Use identical follow_interval on every observer so deadlines tie after deferrals.
        cfg.follow_interval = Some(Duration::from_millis(50));
        let mut spec = GroupSpec::new(gid, cfg);
        spec.role = GroupRole::Observer;
        shard.create_group(Timestamp(0), spec).unwrap();
    }
    let mut now = 1u64;
    drive_persists(&mut shard, &mut now);

    // Advance in 50ms ticks for 16 rounds and count polls per group via outbound cluster_id prefix.
    let mut polls: BTreeMap<u64, usize> = BTreeMap::new();
    for _ in 0..16 {
        now += 50_000_000;
        shard.handle_timeout(Timestamp(now)).unwrap();
        let acts = drive_persists(&mut shard, &mut now);
        for a in acts {
            if let MultiAction::SendBatch(ob) = a {
                for f in ob.frames {
                    let b = f.to_bytes();
                    if let Some(hdr) = quepaxa::peek_header(&b) {
                        let gid = u64::from_le_bytes(hdr.cluster_id[0..8].try_into().unwrap());
                        *polls.entry(gid).or_default() += 1;
                    }
                }
            }
        }
    }
    for g in 1..=4u64 {
        assert!(
            polls.get(&g).copied().unwrap_or(0) >= 1,
            "observer group {g} was starved under equal backoff/interval: {polls:?}"
        );
    }
}

#[test]
fn p2_15_begin_split_respects_limits_while_control_proposals_are_exempt() {
    let mut scfg = MultiShardConfig::new(ShardId(0), 1);
    scfg.max_group_outstanding_proposals = 1;
    scfg.max_shard_outstanding_proposals = 1;
    let mut shard = MultiShard::new(scfg).unwrap();

    let g1 = GroupId(1);
    let g2 = GroupId(2);
    shard.create_group(Timestamp(0), GroupSpec::new(g1, cfg_for(0, &[0, 1, 2], g1))).unwrap();
    shard.create_group(Timestamp(0), GroupSpec::new(g2, cfg_for(0, &[0, 1, 2], g2))).unwrap();
    let mut now = 1u64;
    drive_persists(&mut shard, &mut now);

    // Fill g1's single outstanding slot (which also fills the shard-wide limit of 1).
    shard.propose(Timestamp(now + 1), g1, Bytes::from_static(b"fill")).unwrap();

    // Per-group and shard-wide limits still reject begin_split, while control ops are exempt.
    assert_eq!(
        shard.begin_split(Timestamp(now + 2), g1, GroupId(10), Bytes::from_static(b"split")),
        Err(MultiError::GroupBusy(g1))
    );
    assert_eq!(
        shard.begin_split(Timestamp(now + 3), g2, GroupId(11), Bytes::from_static(b"split")),
        Err(MultiError::ShardBusy)
    );
    assert!(
        shard.propose_reconfiguration(Timestamp(now + 4), g1, vec![NodeId(0), NodeId(1)], Vec::new()).is_ok()
    );
    assert!(
        shard.propose_leader_order(Timestamp(now + 5), g2, vec![NodeId(1), NodeId(0), NodeId(2)]).is_ok()
    );

    // Verify propose_leader_order on GroupBusy g1 and propose_reconfiguration on ShardBusy g2 too.
    let mut shard2 = MultiShard::new(shard.config().clone()).unwrap();
    shard2.create_group(Timestamp(0), GroupSpec::new(g1, cfg_for(0, &[0, 1, 2], g1))).unwrap();
    shard2.create_group(Timestamp(0), GroupSpec::new(g2, cfg_for(0, &[0, 1, 2], g2))).unwrap();
    let mut now2 = 1u64;
    drive_persists(&mut shard2, &mut now2);
    shard2.propose(Timestamp(now2 + 1), g1, Bytes::from_static(b"fill2")).unwrap();
    assert!(
        shard2.propose_leader_order(Timestamp(now2 + 2), g1, vec![NodeId(1), NodeId(0), NodeId(2)]).is_ok()
    );
    assert!(
        shard2
            .propose_reconfiguration(Timestamp(now2 + 3), g2, vec![NodeId(0), NodeId(1)], Vec::new())
            .is_ok()
    );
}

#[test]
fn p2_14_snapshot_permit_revalidates_actual_size_or_requeues() {
    use quepaxa::Slot;
    use quepaxa_multi::{SnapshotBudget, SnapshotBudgetConfig, SnapshotRequest};

    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig::new(2, 100));
    let p1 = budget
        .request(SnapshotRequest {
            group: GroupId(1),
            peer: NodeId(1),
            through: Slot(10),
            estimated_bytes: 60,
        })
        .unwrap();
    let p2 = budget
        .request(SnapshotRequest {
            group: GroupId(2),
            peer: NodeId(2),
            through: Slot(10),
            estimated_bytes: 40,
        })
        .unwrap();
    assert_eq!(budget.inflight_bytes(), 100);

    // Snapshot for group 2 grew from 40 B to 80 B before transmission -> exceeds 100 B cap alongside p1.
    let (ok, woken) = budget.revalidate_or_requeue(p2.id, Slot(20), 80);
    assert!(!ok, "undercharged permit must be requeued instead of exceeding max_inflight_bytes");
    assert!(woken.is_empty());
    assert_eq!(budget.active_count(), 1);
    assert_eq!(budget.inflight_bytes(), 60);
    assert_eq!(budget.queued_len(), 1);

    // Releasing p1 admits group 2 with accurate 80 B reservation and updated watermark.
    let admitted = budget.release(p1.id);
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].group, GroupId(2));
    assert_eq!(admitted[0].through, Slot(20));
    assert_eq!(admitted[0].reserved_bytes, 80);
    assert_eq!(budget.inflight_bytes(), 80);

    // Shrinking a sole or fitting snapshot updates inflight_bytes in place.
    let (ok2, _) = budget.revalidate_or_requeue(admitted[0].id, Slot(25), 50);
    assert!(ok2);
    assert_eq!(budget.inflight_bytes(), 50);
}
