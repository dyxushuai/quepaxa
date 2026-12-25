//! Targeted P0 regression tests for `quepaxa-multi` (Multi-H1 & Multi-H2).

use core::time::Duration;

use bytes::Bytes;
use quepaxa::{Config, DropReason, NodeId, Slot, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId};

const MS: u64 = 1_000_000;

fn spec(id: u64, members: Vec<NodeId>, me: NodeId) -> GroupSpec {
    let gid = GroupId(id);
    let mut cfg = Config::new(gid.to_cluster_id(), me, members, [(id as u8).wrapping_add(23); 32]);
    cfg.retransmit_interval = Duration::from_millis(50);
    cfg.hedge_max = Duration::from_millis(50);
    GroupSpec::new(gid, cfg)
}

fn persist_only(shard: &mut MultiShard, now: Timestamp) -> Vec<MultiAction> {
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
            for a in persist_only(shard, now) {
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
    collected
}

#[test]
fn multi_h1_snapshot_resolving_split_barrier_emits_split_aborted() {
    let g1 = GroupId(1);
    let child1 = GroupId(99);
    let child2 = GroupId(100);
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];

    let mut shards: Vec<MultiShard> = (0..3)
        .map(|i| {
            let mut s = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
            s.create_group(Timestamp(0), spec(1, members.clone(), NodeId(i as u32))).unwrap();
            s
        })
        .collect();
    for s in &mut shards {
        let _ = persist_only(s, Timestamp(0));
    }

    // Node 0 proposes split barrier; Nodes 1 & 2 commit it at slot 0 while replies to Node 0
    // are dropped, so Node 0 remains in SplitState::Proposed with emitted_index == 0.
    let split_id = shards[0].begin_split(Timestamp(1), g1, child1, Bytes::from_static(b"split-1")).unwrap();
    let _ = drive_cluster(&mut shards, &[false, true, true], 25, 12);
    assert_eq!(shards[0].group_emitted_index(g1), Some(0));
    let (through, core_state) = shards[1].group_core_state(g1).expect("node 1 committed split");

    // Installing Node 1's snapshot resolves `split_id` via dedup (`slot <= through` without an
    // accompanying `Action::Commit`), so MultiShard must abort the split rather than emitting
    // `SplitReady` with `split_slot = through`.
    let adopted = shards[0].install_snapshot(Timestamp(400 * MS), g1, through, core_state).unwrap();
    assert!(adopted);

    let out = persist_only(&mut shards[0], Timestamp(401 * MS));
    assert!(
        out.iter().any(|a| matches!(
            a,
            MultiAction::Committed { group, id, slot }
                if *group == g1 && *id == split_id && *slot <= through
        )),
        "expected snapshot-resolved Committed for split barrier, got: {out:?}"
    );
    assert!(
        out.iter().any(|a| matches!(
            a,
            MultiAction::SplitAborted { parent, child, reason: DropReason::Unresolved }
                if *parent == g1 && *child == child1
        )),
        "expected SplitAborted(Unresolved) on snapshot resolution, got: {out:?}"
    );
    assert!(
        !out.iter().any(|a| matches!(a, MultiAction::SplitReady { .. })),
        "must not emit SplitReady from snapshot resolution: {out:?}"
    );
    assert_eq!(shards[0].metrics().splits_aborted, 1);
    assert_eq!(shards[0].take_split_marker(g1, child1), Err(MultiError::InvalidLifecycleState(g1)));

    // Post-snapshot commits (`slot > through`, accompanied by Action::Commit) must emit SplitReady
    // normally and `resolving_snapshot_through` must not linger across turns.
    let _ = drive_cluster(&mut shards, &[true, true, true], 410, 12);
    let _ = shards[0].begin_split(Timestamp(800 * MS), g1, child2, Bytes::from_static(b"split-2")).unwrap();
    let after = drive_cluster(&mut shards, &[true, true, true], 825, 16);
    assert!(
        after[0].iter().any(|a| matches!(
            a,
            MultiAction::SplitReady { parent, child, split_slot, .. }
                if *parent == g1 && *child == child2 && *split_slot > through
        )),
        "expected post-snapshot SplitReady for child2, got: {:?}",
        after[0]
    );
}

#[test]
fn multi_h1_post_snapshot_commit_in_same_drain_emits_split_ready() {
    let g1 = GroupId(1);
    let child = GroupId(77);
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];

    let mut shards: Vec<MultiShard> = (0..3)
        .map(|i| {
            let mut s = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
            s.create_group(Timestamp(0), spec(1, members.clone(), NodeId(i as u32))).unwrap();
            s
        })
        .collect();
    for s in &mut shards {
        let _ = persist_only(s, Timestamp(0));
    }

    // Node 1 commits slot 0 while Node 0 is partitioned from slot 0.
    let _ = shards[1].propose(Timestamp(1), g1, Bytes::from_static(b"slot-0")).unwrap();
    let _ = drive_cluster(&mut shards, &[false, true, true], 10, 8);
    let (snap_through, snap_core) = shards[1].group_core_state(g1).expect("node 1 at slot 0");
    assert_eq!(snap_through, Slot(0));

    // Reconnect and propose split barrier on Node 0; slot 1 commits across the cluster while
    // Node 0 still lacks slot 0, so Node 0 holds slot 1 uncommitted behind slot 0.
    let _ = shards[0].begin_split(Timestamp(300 * MS), g1, child, Bytes::from_static(b"split")).unwrap();
    let _ = drive_cluster(&mut shards, &[true, true, true], 325, 10);

    // Installing snapshot at Slot(0) unblocks held slot 1 in the SAME drain, emitting
    // `Action::Commit { slot: Slot(1) }` and `SplitReady { split_slot: Slot(1) }`.
    if shards[0].group_emitted_index(g1) == Some(0) {
        let adopted = shards[0].install_snapshot(Timestamp(700 * MS), g1, snap_through, snap_core).unwrap();
        assert!(adopted);
        let out = persist_only(&mut shards[0], Timestamp(701 * MS));
        assert!(
            out.iter().any(|a| matches!(
                a,
                MultiAction::SplitReady { parent, child: c, split_slot, .. }
                    if *parent == g1 && *c == child && *split_slot > snap_through
            )),
            "post-snapshot held commit in same drain must emit SplitReady: {out:?}"
        );
        assert_eq!(shards[0].metrics().splits_aborted, 0);
    }
}

#[test]
fn multi_h2_max_ops_per_group_turn_holds_emitted_index_and_core_state_until_drained() {
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_ops_per_group_turn = 2;
    let mut shard = MultiShard::new(cfg).unwrap();
    let g1 = GroupId(1);
    shard.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = persist_only(&mut shard, Timestamp(0));

    for i in 0..4u64 {
        let _ = shard.propose(Timestamp(1 + i), g1, Bytes::from(format!("v{i}"))).unwrap();
    }

    // Drain only the PersistBatch, then complete persistence without polling staged Commits.
    let mut first = Vec::new();
    shard.poll_actions(&mut first);
    for a in &first {
        if let MultiAction::Persist(pb) = a {
            shard.handle_persisted(Timestamp(10), pb.id).unwrap();
        }
    }

    // All 4 slots are committed inside Replica, but 0 Commits have been polled yet.
    assert_eq!(shard.group_emitted_index(g1), Some(0));
    assert_eq!(shard.group_stats(g1).unwrap().emitted_index, 0);
    assert_eq!(shard.group_core_state(g1), None);

    // Each turn pops 2 staged actions (1 Commit + 1 Committed) until all 4 Commits are delivered.
    for expected_emitted in 1..=3u64 {
        let mut turn = Vec::new();
        shard.poll_actions(&mut turn);
        let commits: Vec<_> = turn
            .iter()
            .filter_map(|a| match a {
                MultiAction::Commit { slot, .. } => Some(*slot),
                _ => None,
            })
            .collect();
        assert_eq!(commits, [Slot(expected_emitted - 1)]);
        assert_eq!(shard.group_emitted_index(g1), Some(expected_emitted));
        assert_eq!(shard.group_stats(g1).unwrap().emitted_index, expected_emitted);
        assert_eq!(
            shard.group_core_state(g1),
            None,
            "group_core_state must stay None while Commit actions remain staged"
        );
    }

    // Final turn pops slot 3 Commit + Committed, aligning delivered_emitted with replica.emitted_index.
    let mut final_turn = Vec::new();
    shard.poll_actions(&mut final_turn);
    assert_eq!(shard.group_emitted_index(g1), Some(4));
    assert_eq!(shard.group_stats(g1).unwrap().emitted_index, 4);
    let (through, _cs) = shard.group_core_state(g1).expect("core_state ready once all Commits drained");
    assert_eq!(through, Slot(3));
}

#[test]
fn multi_h2_install_snapshot_advances_delivered_emitted_and_drops_obsolete_staged_commits() {
    let g1 = GroupId(1);
    let members = vec![NodeId(1), NodeId(2), NodeId(0)];

    let mut shards: Vec<MultiShard> = (0..3)
        .map(|i| {
            let mut scfg = MultiShardConfig::new(ShardId(0), 1);
            if i == 0 {
                scfg.max_ops_per_group_turn = 1;
            }
            let mut s = MultiShard::new(scfg).unwrap();
            s.create_group(Timestamp(0), spec(1, members.clone(), NodeId(i as u32))).unwrap();
            s
        })
        .collect();
    for s in &mut shards {
        let _ = persist_only(s, Timestamp(0));
    }

    // Node 0 proposes slot 0; drive Persist on Node 0 but stop polling Node 0 once Commit(0)
    // lands in `staged_actions` (during `handle_message`), keeping `delivered_emitted == 0`.
    let _ = shards[0].propose(Timestamp(1), g1, Bytes::from_static(b"s0")).unwrap();
    let mut t_ms = 10u64;
    for _ in 0..16 {
        let now = Timestamp(t_ms * MS);
        t_ms += 25;
        let mut outbound = Vec::new();
        for (i, shard) in shards.iter_mut().enumerate() {
            if let Some(dl) = shard.next_deadline()
                && dl <= now
            {
                shard.handle_timeout(now).unwrap();
            }
            let actions = if i == 0 && shard.group_stats(g1).unwrap().commit_index > 0 {
                Vec::new()
            } else {
                persist_only(shard, now)
            };
            for a in actions {
                if let MultiAction::SendBatch(ob) = a {
                    let dst = ob.to.0 as usize;
                    for f in ob.frames {
                        outbound.push((dst, f.into_bytes()));
                    }
                }
            }
        }
        for (dst, msg) in outbound {
            shards[dst].handle_message(now, msg).unwrap();
        }
        if shards[0].group_stats(g1).unwrap().commit_index >= 1 {
            break;
        }
    }
    assert!(shards[0].group_stats(g1).unwrap().commit_index >= 1);
    assert_eq!(shards[0].group_emitted_index(g1), Some(0));
    assert_eq!(shards[0].group_core_state(g1), None);

    // Partition Node 0 and advance Nodes 1 & 2 through slots 1 and 2.
    let _ = shards[1].propose(Timestamp(t_ms * MS), g1, Bytes::from_static(b"s1")).unwrap();
    let _ = drive_cluster(&mut shards, &[false, true, true], t_ms + 10, 8);
    let _ = shards[1].propose(Timestamp((t_ms + 250) * MS), g1, Bytes::from_static(b"s2")).unwrap();
    let _ = drive_cluster(&mut shards, &[false, true, true], t_ms + 260, 8);
    let (through, cs) = shards[1].group_core_state(g1).expect("node 1 committed through >= 2");
    assert!(through >= Slot(2), "expected through >= Slot(2), got {through:?}");

    // Installing snapshot advances `delivered_emitted` to `through + 1`, drops obsolete staged
    // `Commit(0)`, and allows remaining staged `Committed` to drain without regressing.
    let adopted = shards[0].install_snapshot(Timestamp((t_ms + 400) * MS), g1, through, cs).unwrap();
    assert!(adopted);
    assert_eq!(shards[0].group_emitted_index(g1), Some(through.0 + 1));
    assert_eq!(shards[0].group_stats(g1).unwrap().emitted_index, through.0 + 1);
    let (n0_through, _) = shards[0].group_core_state(g1).expect("snapshot aligns core_state");
    assert_eq!(n0_through, through);

    let drained = persist_only(&mut shards[0], Timestamp((t_ms + 401) * MS));
    assert!(
        !drained.iter().any(|a| matches!(a, MultiAction::Commit { slot, .. } if *slot <= through)),
        "obsolete staged Commits <= through must be dropped: {drained:?}"
    );
    assert_eq!(shards[0].group_emitted_index(g1), Some(through.0 + 1));
}

#[test]
fn multi_h2_snapshot_dropping_all_staged_commits_keeps_dirty_queue_in_sync() {
    // Follower Node 0 receives only `Commit(0)` into `staged_actions`, then installs a snapshot
    // covering Slot(1), dropping `Commit(0)` and emptying `staged_actions`. Subsequent commits
    // must re-enqueue into `dirty` cleanly without desyncing `dirty` from `staged_actions`.
    let g2 = GroupId(2);
    let members = vec![NodeId(1), NodeId(2), NodeId(0)];
    let mut shards: Vec<MultiShard> = (0..3)
        .map(|i| {
            let mut s = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
            s.create_group(Timestamp(0), spec(2, members.clone(), NodeId(i as u32))).unwrap();
            s
        })
        .collect();
    for s in &mut shards {
        let _ = persist_only(s, Timestamp(0));
    }

    let _ = shards[1].propose(Timestamp(1), g2, Bytes::from_static(b"s0")).unwrap();
    let mut t_ms = 10u64;
    for _ in 0..16 {
        let now = Timestamp(t_ms * MS);
        t_ms += 25;
        let mut outbound = Vec::new();
        for (i, shard) in shards.iter_mut().enumerate() {
            if let Some(dl) = shard.next_deadline()
                && dl <= now
            {
                shard.handle_timeout(now).unwrap();
            }
            if i == 0 && shard.group_stats(g2).unwrap().commit_index > 0 {
                continue;
            }
            for a in persist_only(shard, now) {
                if let MultiAction::SendBatch(ob) = a {
                    let dst = ob.to.0 as usize;
                    for f in ob.frames {
                        outbound.push((dst, f.into_bytes()));
                    }
                }
            }
        }
        for (dst, msg) in outbound {
            shards[dst].handle_message(now, msg).unwrap();
        }
        if shards[0].group_stats(g2).unwrap().commit_index >= 1
            && shards[1].group_emitted_index(g2).unwrap() >= 1
        {
            break;
        }
    }
    assert!(shards[0].group_stats(g2).unwrap().commit_index >= 1);
    assert_eq!(shards[0].group_emitted_index(g2), Some(0));
    assert_eq!(shards[0].group_core_state(g2), None);

    // Advance Nodes 1 & 2 to Slot(1) while Node 0 does not receive messages.
    let _ = shards[1].propose(Timestamp(t_ms * MS), g2, Bytes::from_static(b"s1")).unwrap();
    let _ = drive_cluster(&mut shards, &[false, true, true], t_ms + 10, 12);
    let (through, cs) = shards[1].group_core_state(g2).expect("node 1 committed slot 1");
    assert!(through >= Slot(1));

    // Install snapshot on Node 0: drops staged Commit(0), leaving `staged_actions` empty.
    assert!(shards[0].install_snapshot(Timestamp((t_ms + 400) * MS), g2, through, cs).unwrap());
    assert_eq!(shards[0].group_emitted_index(g2), Some(through.0 + 1));
    let _ = persist_only(&mut shards[0], Timestamp((t_ms + 401) * MS));

    // Post-snapshot commit on Node 0 must push into `dirty` and deliver cleanly.
    let _ = shards[1].propose(Timestamp((t_ms + 500) * MS), g2, Bytes::from_static(b"s2")).unwrap();
    let after = drive_cluster(&mut shards, &[true, true, true], t_ms + 510, 16);
    assert!(
        after[0]
            .iter()
            .any(|a| matches!(a, MultiAction::Commit { group, slot, .. } if *group == g2 && *slot > through)),
        "expected post-snapshot Commit on Node 0: {:?}",
        after[0]
    );
    assert_eq!(shards[0].group_emitted_index(g2), Some(through.0 + 2));
}
