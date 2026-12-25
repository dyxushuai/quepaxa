//! Focused mutation-killing tests for `quepaxa-multi` lifecycle & retirement paths:
//! `groups_retired`, `remove_group` split/merge abort metrics, `begin_split`/`begin_merge_drain`/
//! `complete_merge_remove` metrics, `abort_lifecycle_on_fence`, and `on_group_dropped` guards.

use bytes::Bytes;
use core::time::Duration;
use quepaxa::{Config, DropReason, NodeId, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupPriority, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId,
    SplitInit,
};

const MS: u64 = 1_000_000;

fn spec(id: u64, members: Vec<NodeId>, me: NodeId) -> GroupSpec {
    let gid = GroupId(id);
    let mut cfg = Config::new(gid.to_cluster_id(), me, members, [(id as u8).wrapping_add(19); 32]);
    cfg.retransmit_interval = Duration::from_millis(50);
    cfg.hedge_max = Duration::from_millis(50);
    GroupSpec::new(gid, cfg)
}

fn persist_all(shard: &mut MultiShard, now: Timestamp) -> Vec<MultiAction> {
    let mut all = Vec::new();
    let mut batch = Vec::new();
    loop {
        batch.clear();
        shard.poll_actions(&mut batch);
        if batch.is_empty() {
            break;
        }
        let mut persist_ids = Vec::new();
        for a in batch.drain(..) {
            if let MultiAction::Persist(pb) = &a {
                persist_ids.push(pb.id);
            }
            all.push(a);
        }
        for id in persist_ids {
            shard.handle_persisted(now, id).unwrap();
        }
    }
    all
}

fn drive_cluster(
    shards: &mut [MultiShard],
    deliver_to: &[bool],
    start_ms: u64,
    steps: u64,
) -> Vec<Vec<MultiAction>> {
    let n = shards.len();
    let mut collected: Vec<Vec<MultiAction>> = (0..n).map(|_| Vec::new()).collect();
    for step in 0..steps {
        let now = Timestamp((start_ms + step * 25) * MS);
        let mut outbound: Vec<(usize, Bytes)> = Vec::new();
        for (i, shard) in shards.iter_mut().enumerate() {
            if let Some(dl) = shard.next_deadline()
                && dl <= now
            {
                shard.handle_timeout(now).unwrap();
            }
            for a in persist_all(shard, now) {
                if let MultiAction::SendBatch(ob) = &a {
                    let dst = ob.to.0 as usize;
                    if dst < n && deliver_to[dst] {
                        for f in &ob.frames {
                            outbound.push((dst, f.clone().into_bytes()));
                        }
                    }
                }
                collected[i].push(a);
            }
        }
        for (dst, msg) in outbound {
            shards[dst].handle_message(now, msg).unwrap();
        }
    }
    let end_now = Timestamp((start_ms + steps * 25) * MS);
    for (i, shard) in shards.iter_mut().enumerate() {
        collected[i].extend(persist_all(shard, end_now));
    }
    collected
}

#[test]
fn lifecycle_metrics_fence_abort_and_remove_group_aborts() {
    let g1 = GroupId(1);
    let g2 = GroupId(2);
    let child = GroupId(10);

    // 1) begin_split -> SplitReady -> complete_split, checking splits_started == 1.
    let mut s = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    s.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = persist_all(&mut s, Timestamp(0));
    s.begin_split(Timestamp(1), g1, child, Bytes::from_static(b"split")).unwrap();
    assert_eq!(s.metrics().splits_started, 1);
    let out = persist_all(&mut s, Timestamp(2));
    assert!(out.iter().any(
        |a| matches!(a, MultiAction::SplitReady { parent, child: c, .. } if *parent == g1 && *c == child)
    ));
    let marker = s.take_split_marker(g1, child).unwrap();
    s.complete_split_with_marker(
        Timestamp(3),
        &marker,
        spec(10, vec![NodeId(0)], NodeId(0)),
        SplitInit::Fresh,
    )
    .unwrap();
    let _ = persist_all(&mut s, Timestamp(3));
    assert_eq!(s.metrics().splits_completed, 1);

    // Commit one slot on child so commit_index >= 1 while in_flight_props is empty.
    s.propose(Timestamp(3), child, Bytes::from_static(b"c0")).unwrap();
    let _ = persist_all(&mut s, Timestamp(3));

    // 2) begin_merge_drain (empty in_flight_props) -> MergeDrainReady -> complete_merge_remove.
    s.begin_merge_drain(Timestamp(4), child, g1).unwrap();
    assert_eq!(s.metrics().merges_started, 1);
    let out = persist_all(&mut s, Timestamp(5));
    assert!(out.iter().any(|a| matches!(a, MultiAction::MergeDrainReady { source, target, .. } if *source == child && *target == g1)));
    s.complete_merge_remove(child).unwrap();
    assert_eq!(s.metrics().merges_completed, 1);

    // 3) begin_merge_drain (non-empty in_flight_props) -> merges_started increments; then remove_group
    //    increments merges_aborted and emits MergeAborted.
    s.create_group(Timestamp(6), spec(2, vec![NodeId(0)], NodeId(0))).unwrap();
    s.propose(Timestamp(7), g2, Bytes::from_static(b"inflight")).unwrap();
    s.begin_merge_drain(Timestamp(8), g2, g1).unwrap();
    assert_eq!(s.metrics().merges_started, 2);
    s.remove_group(g2).unwrap();
    assert_eq!(s.metrics().merges_aborted, 1);
    let mut acts = Vec::new();
    s.poll_actions(&mut acts);
    assert!(acts.iter().any(
        |a| matches!(a, MultiAction::MergeAborted { source, target } if *source == g2 && *target == g1)
    ));

    // 4) remove_group during SplitState::Proposed increments splits_aborted and emits SplitAborted.
    let g3 = GroupId(3);
    s.create_group(Timestamp(9), spec(3, vec![NodeId(0)], NodeId(0))).unwrap();
    s.begin_split(Timestamp(10), g3, GroupId(30), Bytes::from_static(b"sp")).unwrap();
    s.remove_group(g3).unwrap();
    assert_eq!(s.metrics().splits_aborted, 1);
    acts.clear();
    s.poll_actions(&mut acts);
    assert!(acts.iter().any(|a| matches!(a, MultiAction::SplitAborted { parent, child: c, .. } if *parent == g3 && *c == GroupId(30))));

    // 5) Fencing a group in MergeState::DrainReady (zero pending proposals & zero pending reads):
    //    kills `abort_lifecycle_on_fence -> ()`, `emit_merge_aborted: += -> *=`,
    //    and `on_group_dropped` line 292 `|| -> &&` & `reason == Fenced -> !=`.
    let mut sm = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    sm.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    sm.create_group(Timestamp(0), spec(2, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = persist_all(&mut sm, Timestamp(0));
    sm.propose(Timestamp(1), g1, Bytes::from_static(b"m0")).unwrap();
    let _ = persist_all(&mut sm, Timestamp(1));
    sm.begin_merge_drain(Timestamp(2), g1, g2).unwrap();
    let out = persist_all(&mut sm, Timestamp(2));
    assert!(out.iter().any(|a| matches!(a, MultiAction::MergeDrainReady { .. })));
    sm.fence_group(Timestamp(3), g1).unwrap();
    assert_eq!(sm.metrics().merges_aborted, 1);
    acts.clear();
    sm.poll_actions(&mut acts);
    assert!(acts.iter().any(
        |a| matches!(a, MultiAction::MergeAborted { source, target } if *source == g1 && *target == g2)
    ));

    // 6) Prior proposal + SplitState::Proposed + fence_group:
    //    `p1` drops with Fenced BEFORE `barrier`, so `||` emits SplitAborted before Dropped(barrier)
    //    whereas `&&` delays SplitAborted until after Dropped(barrier).
    let mut ss = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    ss.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    let p1 = ss.propose(Timestamp(1), g1, Bytes::from_static(b"p1")).unwrap();
    let barrier = ss.begin_split(Timestamp(1), g1, child, Bytes::from_static(b"sp")).unwrap();
    assert_ne!(p1, barrier);
    ss.fence_group(Timestamp(2), g1).unwrap();
    assert_eq!(ss.metrics().splits_aborted, 1);
    acts.clear();
    ss.poll_actions(&mut acts);
    let pos_abort = acts
        .iter()
        .position(|a| matches!(a, MultiAction::SplitAborted { parent, child: c, reason: DropReason::Fenced } if *parent == g1 && *c == child))
        .expect("SplitAborted");
    let pos_barrier_drop = acts
        .iter()
        .position(|a| matches!(a, MultiAction::Dropped { group, id, reason: DropReason::Fenced } if *group == g1 && *id == barrier))
        .expect("Dropped(barrier)");
    assert!(pos_abort < pos_barrier_drop, "SplitAborted must fire on first Fenced drop: {acts:?}");
}

#[test]
fn on_group_dropped_ignores_unrelated_non_fenced_drop_during_split() {
    // 3-node cluster for GroupId(1). Node 0 proposes a reconfiguration `reconf0` and shares it
    // with Nodes 1 & 2, which commit slot 0 without replying to Node 0. Node 0 then starts
    // `begin_split` (entering SplitState::Proposed) and installs Node 1's snapshot covering Slot(0).
    // Installing the snapshot drops `reconf0` with DropReason::Unresolved (id != barrier_id and
    // reason != Fenced), which MUST NOT abort the in-flight split!
    let g1 = GroupId(1);
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut shards: Vec<MultiShard> = (0..3)
        .map(|i| {
            let mut s = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
            s.create_group(Timestamp(0), spec(1, members.clone(), NodeId(i as u32))).unwrap();
            s
        })
        .collect();

    let reconf_id = shards[0]
        .propose_reconfiguration(Timestamp(1), g1, members.clone(), vec![NodeId(1), NodeId(0), NodeId(2)])
        .unwrap();
    // Deliver Node 0's initial outbound messages ONLY to Nodes 1 and 2 (block replies back to Node 0).
    let _ = drive_cluster(&mut shards, &[false, true, true], 1, 15);
    assert_eq!(shards[0].group_emitted_index(g1), Some(0));
    assert!(shards[1].group_emitted_index(g1).unwrap() >= 1);

    let (through, core_state) = shards[1].group_core_state(g1).expect("core_state at slot 0");
    assert!(through >= Slot(0));

    // Start split on Node 0 while reconf_id is still unresolved locally.
    shards[0].begin_split(Timestamp(500 * MS), g1, GroupId(99), Bytes::from_static(b"split")).unwrap();
    let adopted = shards[0].install_snapshot(Timestamp(501 * MS), g1, through, core_state).unwrap();
    assert!(adopted);

    let out = persist_all(&mut shards[0], Timestamp(502 * MS));
    assert!(
        out.iter().any(|a| matches!(
            a,
            MultiAction::Dropped { group, id, reason: DropReason::Unresolved }
                if *group == g1 && *id == reconf_id
        )),
        "expected Unresolved drop for reconf_id, got {out:?}"
    );
    assert_eq!(shards[0].metrics().splits_aborted, 0, "unrelated Unresolved drop must not abort split");
    assert!(!out.iter().any(|a| matches!(a, MultiAction::SplitAborted { .. })));
}

#[test]
fn replica_retirement_increments_groups_retired_metric() {
    let g1 = GroupId(1);
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut shards: Vec<MultiShard> = (0..3)
        .map(|i| {
            let mut s = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
            s.create_group(Timestamp(0), spec(1, members.clone(), NodeId(i as u32))).unwrap();
            s
        })
        .collect();

    // Remove NodeId(2) from membership.
    shards[0].propose_reconfiguration(Timestamp(1), g1, vec![NodeId(0), NodeId(1)], vec![]).unwrap();
    let all = drive_cluster(&mut shards, &[true, true, true], 1, 40);
    assert!(
        all[2].iter().any(|a| matches!(a, MultiAction::GroupRetired { group, .. } if *group == g1)),
        "expected NodeId(2) to emit GroupRetired"
    );
    assert_eq!(shards[2].metrics().groups_retired, 1);
}

#[test]
fn propose_group_batch_enforces_group_and_shard_count_byte_priority_and_metrics() {
    let g1 = GroupId(1);
    let g2 = GroupId(2);
    let g3 = GroupId(3);

    // 1) Group proposal count limit: partial defer + all-deferred path (`+ -> *`, `|| -> &&`, `+= -> *=/-=`).
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_group_outstanding_proposals = 1;
    cfg.max_group_outstanding_bytes = 1000;
    cfg.max_shard_outstanding_proposals = 10;
    cfg.max_shard_outstanding_bytes = 1000;
    let mut shard = MultiShard::new(cfg).unwrap();
    shard.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    let r1 = shard
        .propose_batch(Timestamp(1), vec![(g1, Bytes::from_static(b"a")), (g1, Bytes::from_static(b"b"))]);
    assert!(r1[0].is_ok() && r1[1] == Err(MultiError::GroupBusy(g1)));
    assert_eq!(shard.metrics().group_busy_rejects, 1);
    let r2 = shard
        .propose_batch(Timestamp(2), vec![(g1, Bytes::from_static(b"c")), (g1, Bytes::from_static(b"d"))]);
    assert_eq!(r2, vec![Err(MultiError::GroupBusy(g1)), Err(MultiError::GroupBusy(g1))]);
    assert_eq!(shard.metrics().group_busy_rejects, 3);

    // 2) Group byte limit exact boundary (`>` -> `>=`, `>` -> `==`, `|| -> &&`).
    let mut bcfg = MultiShardConfig::new(ShardId(0), 1);
    bcfg.max_group_outstanding_proposals = 10;
    bcfg.max_group_outstanding_bytes = 5;
    bcfg.max_shard_outstanding_proposals = 10;
    bcfg.max_shard_outstanding_bytes = 100;
    let mut bshard = MultiShard::new(bcfg).unwrap();
    bshard.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    let br = bshard.propose_batch(
        Timestamp(1),
        vec![
            (g1, Bytes::from_static(b"12")),
            (g1, Bytes::from_static(b"345")),
            (g1, Bytes::from_static(b"123456")),
        ],
    );
    assert!(br[0].is_ok() && br[1].is_ok() && br[2] == Err(MultiError::GroupBusy(g1)));
    assert_eq!(bshard.metrics().group_busy_rejects, 1);

    // 3) Shard proposal count limit, priority bypass (`==` -> `!=`), acc_p & shard_outstanding_proposals.
    let mut scfg = MultiShardConfig::new(ShardId(0), 1);
    scfg.max_group_outstanding_proposals = 10;
    scfg.max_shard_outstanding_proposals = 2;
    scfg.max_group_outstanding_bytes = 1000;
    scfg.max_shard_outstanding_bytes = 1000;
    let mut sshard = MultiShard::new(scfg).unwrap();
    sshard.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    sshard.create_group(Timestamp(0), spec(2, vec![NodeId(0)], NodeId(0))).unwrap();
    let mut hi = spec(3, vec![NodeId(0)], NodeId(0));
    hi.priority = GroupPriority::High;
    sshard.create_group(Timestamp(0), hi).unwrap();
    let sr1 = sshard.propose_batch(
        Timestamp(1),
        vec![(g1, Bytes::from_static(b"a")), (g1, Bytes::from_static(b"b")), (g1, Bytes::from_static(b"c"))],
    );
    assert!(sr1[0].is_ok() && sr1[1].is_ok() && sr1[2] == Err(MultiError::ShardBusy));
    assert_eq!(sshard.metrics().shard_busy_rejects, 1);
    let sr2 = sshard
        .propose_batch(Timestamp(2), vec![(g2, Bytes::from_static(b"x")), (g2, Bytes::from_static(b"y"))]);
    assert_eq!(sr2, vec![Err(MultiError::ShardBusy), Err(MultiError::ShardBusy)]);
    assert_eq!(sshard.metrics().shard_busy_rejects, 3);
    let sr3 = sshard
        .propose_batch(Timestamp(3), vec![(g3, Bytes::from_static(b"h1")), (g3, Bytes::from_static(b"h2"))]);
    assert!(sr3.iter().all(Result::is_ok));

    // 4) Shard byte limit exact boundary (`>` -> `>=`, `>` -> `==`, `|| -> &&`).
    let mut sbcfg = MultiShardConfig::new(ShardId(0), 1);
    sbcfg.max_group_outstanding_proposals = 10;
    sbcfg.max_shard_outstanding_proposals = 10;
    sbcfg.max_group_outstanding_bytes = 100;
    sbcfg.max_shard_outstanding_bytes = 5;
    let mut sbshard = MultiShard::new(sbcfg).unwrap();
    sbshard.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    let sbr = sbshard.propose_batch(
        Timestamp(1),
        vec![
            (g1, Bytes::from_static(b"12")),
            (g1, Bytes::from_static(b"345")),
            (g1, Bytes::from_static(b"123456")),
        ],
    );
    assert!(sbr[0].is_ok() && sbr[1].is_ok() && sbr[2] == Err(MultiError::ShardBusy));
    assert_eq!(sbshard.metrics().shard_busy_rejects, 1);
}
