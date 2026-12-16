//! Focused mutation-killing tests for `quepaxa-multi` shard runtime paths:
//! outbound priority/class ordering, `BatchTable` idle & batch boundary, straggler `through`,
//! group registration/recovery/removal & observer staggering, observer urgency/throttling,
//! and `handle_message` metrics/rejection gating.

use bytes::Bytes;
use core::time::Duration;
use quepaxa::{Config, Frame, NodeId, OutboundClass, PlacementConfig, RttSource, Slot, Timestamp};
use quepaxa_multi::{
    CompactReason, GroupId, GroupPriority, GroupRole, GroupSpec, MultiAction, MultiShard, MultiShardConfig,
    ShardId,
};

const MS: u64 = 1_000_000;

fn spec(id: u64, members: Vec<NodeId>, me: NodeId) -> GroupSpec {
    let gid = GroupId(id);
    let mut cfg = Config::new(gid.to_cluster_id(), me, members, [(id as u8).wrapping_add(11); 32]);
    cfg.retransmit_interval = Duration::from_millis(100);
    cfg.hedge_max = Duration::from_millis(100);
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

fn drive_pair(a: &mut MultiShard, a_id: NodeId, b: &mut MultiShard, b_id: NodeId, gid: GroupId) {
    for step in 0..20u64 {
        let now = Timestamp((step + 2) * MS);
        for act in persist_all(a, now) {
            if let MultiAction::SendBatch(ob) = act
                && ob.to == b_id
            {
                for f in ob.frames {
                    b.handle_message(now, f.into_bytes()).unwrap();
                }
            }
        }
        for act in persist_all(b, now) {
            if let MultiAction::SendBatch(ob) = act
                && ob.to == a_id
            {
                for f in ob.frames {
                    a.handle_message(now, f.into_bytes()).unwrap();
                }
            }
        }
        if a.group_stats(gid).unwrap().commit_index >= 1 && b.group_stats(gid).unwrap().commit_index >= 1 {
            break;
        }
    }
}

#[test]
fn outbound_queue_orders_priority_and_traffic_classes_and_reports_non_idle() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut peer1 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g1 = GroupId(1);
    let g2 = GroupId(2);
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];

    // Commit slot 0 on g1 (NodeId(0) is leader, NodeId(1) is follower) so Placement activates probing on NodeId(1).
    let mut s0 = spec(1, members.clone(), NodeId(0));
    s0.config.inline_batch_bytes = 64;
    let mut pl = PlacementConfig::default();
    pl.rtt_source = RttSource::Probe;
    s0.config.placement = Some(pl);

    let mut s1 = spec(1, members.clone(), NodeId(1));
    s1.config.inline_batch_bytes = 64;
    let mut pl1 = PlacementConfig::default();
    pl1.rtt_source = RttSource::Probe;
    s1.config.placement = Some(pl1);

    // Run `shard` as NodeId(1) (follower on g1) so proposing > inline_batch_bytes emits Bulk (Body::Data)
    // + Consensus (Body::Forward) directly to leader NodeId(0), while placement emits Control (RttProbe).
    peer1.create_group(Timestamp(0), s0).unwrap();
    shard.create_group(Timestamp(0), s1).unwrap();
    peer1.propose(Timestamp(1), g1, Bytes::from_static(b"warmup")).unwrap();
    drive_pair(&mut peer1, NodeId(0), &mut shard, NodeId(1), g1);
    let _ = persist_all(&mut shard, Timestamp(30 * MS));
    assert!(shard.group_stats(g1).unwrap().commit_index >= 1);
    let probe_dl = shard.next_deadline().expect("active placement probe deadline");

    let mut s2 = spec(2, members, NodeId(1));
    s2.priority = GroupPriority::High;
    shard.create_group(Timestamp(30 * MS), s2).unwrap();
    let _ = persist_all(&mut shard, Timestamp(30 * MS));

    // Stage ALL of these in shard.outbound simultaneously BEFORE calling poll_actions:
    // - High g2: read_barrier -> High Consensus
    // - Normal g1 (follower): propose(256B) -> Bulk (Body::Data) + Consensus (Body::Forward) to NodeId(0)
    // - Normal g1: handle_timeout(probe_dl) -> Control (RttProbe) to NodeId(0)
    shard.read_barrier(probe_dl, g2).unwrap();
    shard.propose(probe_dl, g1, Bytes::from(vec![0xAB; 256])).unwrap();
    shard.handle_timeout(probe_dl).unwrap();

    let mut acts = Vec::new();
    shard.poll_actions(&mut acts);
    let sends: Vec<_> = acts
        .iter()
        .filter_map(|a| match a {
            MultiAction::SendBatch(ob) => Some(ob),
            _ => None,
        })
        .collect();

    // High priority batches must precede Normal priority batches (kills `delete !` in OutboundQueue::push).
    let first_normal = sends.iter().position(|b| !b.high_priority).expect("normal batch");
    let last_high = sends.iter().rposition(|b| b.high_priority).expect("high batch");
    assert!(last_high < first_normal, "High must precede Normal: {sends:?}");

    // Normal batches to NodeId(0) must separate Control < Consensus < Bulk in strict order
    // (kills deleting Control or Bulk arms in ClassKey::from_class).
    let n0_classes: Vec<OutboundClass> =
        sends.iter().filter(|b| !b.high_priority && b.to == NodeId(0)).map(|b| b.class).collect();
    assert_eq!(n0_classes, vec![OutboundClass::Control, OutboundClass::Consensus, OutboundClass::Bulk]);
    assert!(shard.metrics().outbound_batches >= 3);
    assert!(shard.metrics().outbound_frames_coalesced >= 3);

    // OutboundQueue::is_empty -> true kill: stage ONLY an outbound send, remove the group, assert !is_idle().
    let mut s_out = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut s_p = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut ps = spec(6, vec![NodeId(0), NodeId(1), NodeId(2)], NodeId(0));
    let mut pl2 = PlacementConfig::default();
    pl2.rtt_source = RttSource::Probe;
    ps.config.placement = Some(pl2);
    s_out.create_group(Timestamp(0), ps).unwrap();
    s_p.create_group(Timestamp(0), spec(6, vec![NodeId(0), NodeId(1), NodeId(2)], NodeId(1))).unwrap();
    s_out.propose(Timestamp(1), GroupId(6), Bytes::from_static(b"w")).unwrap();
    drive_pair(&mut s_out, NodeId(0), &mut s_p, NodeId(1), GroupId(6));
    let _ = persist_all(&mut s_out, Timestamp(30 * MS));
    let dl = s_out.next_deadline().expect("probe dl");
    s_out.handle_timeout(dl).unwrap(); // stages Control RttProbe in outbound, 0 props/reads/persists
    s_out.remove_group(GroupId(6)).unwrap(); // detached_actions is empty; ONLY outbound is non-empty!
    assert!(!s_out.is_idle(), "staged outbound batch must keep shard non-idle");
    acts.clear();
    s_out.poll_actions(&mut acts);
    assert!(acts.iter().any(|a| matches!(a, MultiAction::SendBatch(_))));
    assert!(s_out.is_idle());
}

#[test]
fn persist_batch_table_idle_and_exact_byte_boundary_and_metrics() {
    // 1) BatchTable::is_empty (`-> true` and `&& -> ||`): pending empty, in_flight non-empty,
    //    all other MultiShard::is_idle() conjuncts true.
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g1 = GroupId(1);
    shard.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = persist_all(&mut shard, Timestamp(0));
    shard.propose(Timestamp(1), g1, Bytes::from_static(b"abc")).unwrap();
    let mut acts = Vec::new();
    shard.poll_actions(&mut acts);
    let batch_id = acts
        .iter()
        .find_map(|a| match a {
            MultiAction::Persist(pb) => Some(pb.id),
            _ => None,
        })
        .expect("persist batch");
    shard.remove_group(g1).unwrap();
    acts.clear();
    shard.poll_actions(&mut acts); // drains detached Dropped; in_flight still holds batch_id
    assert!(!shard.is_idle(), "in-flight persist batch must keep shard non-idle");
    shard.handle_persisted(Timestamp(2), batch_id).unwrap();
    assert!(shard.is_idle());

    // 2) BatchTable::take_batch (`>` -> `>=`): two groups whose combined bytes == max_persist_batch_bytes
    //    must coalesce into a SINGLE PersistBatch.
    let mut probe = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    probe.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = persist_all(&mut probe, Timestamp(0));
    probe.propose(Timestamp(1), GroupId(1), Bytes::from_static(b"hello")).unwrap();
    acts.clear();
    probe.poll_actions(&mut acts);
    let single_bytes = acts
        .iter()
        .find_map(|a| match a {
            MultiAction::Persist(pb) => Some(pb.total_bytes()),
            _ => None,
        })
        .expect("measured persist bytes");

    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_persist_batch_bytes = single_bytes * 2;
    let mut exact = MultiShard::new(cfg).unwrap();
    exact.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    exact.create_group(Timestamp(0), spec(2, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = persist_all(&mut exact, Timestamp(0));
    exact.propose(Timestamp(1), GroupId(1), Bytes::from_static(b"hello")).unwrap();
    exact.propose(Timestamp(1), GroupId(2), Bytes::from_static(b"hello")).unwrap();
    acts.clear();
    exact.poll_actions(&mut acts);
    let persist_batches: Vec<_> = acts
        .iter()
        .filter_map(|a| match a {
            MultiAction::Persist(pb) => Some(pb),
            _ => None,
        })
        .collect();
    assert_eq!(persist_batches.len(), 1, "exact byte cap must coalesce both groups into 1 batch");
    assert_eq!(persist_batches[0].groups.len(), 2);
    assert!(exact.metrics().persist_batches >= 1);
    assert!(exact.metrics().persist_groups_coalesced >= 2);
    assert!(exact.metrics().persist_records_coalesced >= persist_batches[0].total_records() as u64);
}

#[test]
fn straggler_through_sync_accounting_group_stats_idle_and_group_lifecycle_metrics() {
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.straggler_retained_slots = 2;
    cfg.straggler_cooldown_ns = 0;
    let mut shard = MultiShard::new(cfg).unwrap();
    let g1 = GroupId(1);
    let g2 = GroupId(2);

    shard.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    assert_eq!(shard.metrics().groups_created, 1);
    let mut disk = Vec::new();
    for a in persist_all(&mut shard, Timestamp(0)) {
        if let MultiAction::Persist(pb) = a {
            for gp in pb.groups {
                disk.extend(gp.records.into_iter().map(Frame::into_bytes));
            }
        }
    }
    assert_eq!(shard.metrics().active_groups, 0);

    // Proposing transitions g1 from idle -> active (`sync_group_accounting`: `!=` and `+= 1`).
    shard.propose(Timestamp(1), g1, Bytes::from_static(b"s0")).unwrap();
    assert_eq!(shard.metrics().active_groups, 1);
    for a in persist_all(&mut shard, Timestamp(2)) {
        if let MultiAction::Persist(pb) = a {
            for gp in pb.groups {
                disk.extend(gp.records.into_iter().map(Frame::into_bytes));
            }
        }
    }
    assert_eq!(shard.metrics().active_groups, 0);
    assert!(shard.group_stats(g1).unwrap().is_idle);

    // On an idle 1-node group, read_barrier resolves synchronously into staged_actions while
    // replica.is_idle() stays true -> kills `MultiShard::group_stats` `&&` -> `||`.
    shard.read_barrier(Timestamp(2), g1).unwrap();
    assert!(!shard.group_stats(g1).unwrap().is_idle);
    let mut acts = Vec::new();
    shard.poll_actions(&mut acts);
    assert!(shard.group_stats(g1).unwrap().is_idle);

    // Commit slot 1 so emitted_index() == 2 -> RecommendCompact.through MUST be Slot(1).
    shard.propose(Timestamp(3), g1, Bytes::from_static(b"s1")).unwrap();
    let out = persist_all(&mut shard, Timestamp(4));
    let rec = out
        .iter()
        .find_map(|a| match a {
            MultiAction::RecommendCompact { group, through, reason, .. } => Some((*group, *through, *reason)),
            _ => None,
        })
        .expect("RecommendCompact after 2 retained slots");
    assert_eq!(rec, (g1, Slot(1), CompactReason::RetainedSlots));

    // Recover into a fresh shard -> groups_recovered == 1, remove -> groups_removed == 1.
    let mut rec_shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    rec_shard.recover_group(Timestamp(5), spec(1, vec![NodeId(0)], NodeId(0)), disk).unwrap();
    assert_eq!(rec_shard.metrics().groups_recovered, 1);
    rec_shard.remove_group(g1).unwrap();
    assert_eq!(rec_shard.metrics().groups_removed, 1);

    // Observer stagger: GroupId(18) has 18 % 16 == 2 (vs 18 + 16 == 34, 18 / 16 == 1).
    let mut obs_shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut obs = spec(18, vec![NodeId(1)], NodeId(0));
    obs.role = GroupRole::Observer;
    obs.config.follow_interval = Some(Duration::from_millis(160));
    obs_shard.create_group(Timestamp(0), obs).unwrap();
    assert_eq!(obs_shard.next_deadline(), Some(Timestamp(180 * MS)));

    // remove_group dirty.retain (`!=` -> `==`): stage commits for BOTH g1 and g2, remove g1,
    // verify g2's staged Commit is still delivered by poll_actions.
    shard.create_group(Timestamp(5), spec(2, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = persist_all(&mut shard, Timestamp(5));
    shard.propose(Timestamp(6), g1, Bytes::from_static(b"a")).unwrap();
    shard.propose(Timestamp(6), g2, Bytes::from_static(b"b")).unwrap();
    acts.clear();
    shard.poll_actions(&mut acts);
    for a in &acts {
        if let MultiAction::Persist(pb) = a {
            shard.handle_persisted(Timestamp(7), pb.id).unwrap();
        }
    }
    shard.remove_group(g1).unwrap();
    acts.clear();
    shard.poll_actions(&mut acts);
    assert!(acts.iter().any(|a| matches!(a, MultiAction::Commit { group, .. } if *group == g2)));
}

#[test]
fn observer_throttling_urgency_and_handle_message_metrics_and_rejection_gate() {
    let mut cfg = MultiShardConfig::new(ShardId(0), 1);
    cfg.max_observer_polls_per_tick = 1;

    // 1) Two voters due simultaneously with limit=1 must NEVER defer (`is_observer -> true`).
    let mut voters = MultiShard::new(cfg.clone()).unwrap();
    voters.create_group(Timestamp(0), spec(1, vec![NodeId(0), NodeId(1), NodeId(2)], NodeId(0))).unwrap();
    voters.create_group(Timestamp(0), spec(2, vec![NodeId(0), NodeId(1), NodeId(2)], NodeId(0))).unwrap();
    let _ = persist_all(&mut voters, Timestamp(0));
    voters.propose(Timestamp(0), GroupId(1), Bytes::from_static(b"v1")).unwrap();
    voters.propose(Timestamp(0), GroupId(2), Bytes::from_static(b"v2")).unwrap();
    let _ = persist_all(&mut voters, Timestamp(0));
    let dl = voters.next_deadline().expect("voter deadline");
    voters.handle_timeout(dl).unwrap();
    assert_eq!(voters.metrics().observer_polls_deferred, 0);

    // 2) Voter (GroupId(1)) + idle observer (GroupId(16)) due together with limit=1:
    //    voter must NOT consume idle_observer_polls (kills `handle_timeout` line 474 `&&` -> `||`).
    let mut mix = MultiShard::new(cfg.clone()).unwrap();
    mix.create_group(Timestamp(0), spec(1, vec![NodeId(0), NodeId(1), NodeId(2)], NodeId(0))).unwrap();
    let _ = persist_all(&mut mix, Timestamp(0));
    mix.propose(Timestamp(0), GroupId(1), Bytes::from_static(b"v")).unwrap();
    let _ = persist_all(&mut mix, Timestamp(0));
    let v_dl = mix.next_deadline().expect("voter dl");
    let mut o16 = spec(16, vec![NodeId(1)], NodeId(0));
    o16.role = GroupRole::Observer;
    o16.config.follow_interval = Some(Duration::from_nanos(v_dl.0));
    mix.create_group(Timestamp(0), o16).unwrap();
    mix.handle_timeout(v_dl).unwrap();
    assert_eq!(mix.metrics().observer_polls_deferred, 0);

    // 3) Pending read makes observer o32 urgent even when o16 consumed the 1 idle poll
    //    (kills `has_urgent_observer_work -> false` and `||` -> `&&`).
    let mut obs_read = MultiShard::new(cfg.clone()).unwrap();
    for id in [16u64, 32u64] {
        let mut s = spec(id, vec![NodeId(1)], NodeId(0));
        s.role = GroupRole::Observer;
        s.config.follow_interval = Some(Duration::from_millis(100));
        obs_read.create_group(Timestamp(0), s).unwrap();
    }
    obs_read.read_barrier(Timestamp(0), GroupId(32)).unwrap();
    obs_read.handle_timeout(Timestamp(100 * MS)).unwrap();
    assert_eq!(obs_read.metrics().observer_polls_deferred, 0);

    // 4) Valid peer message addressed to NodeId(2) carrying commit_index >= 1 makes observer o32 urgent
    //    (kills `has_urgent_observer_work` `>` -> `<` AND `handle_message` `==` -> `!=`).
    let m3 = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut peer0 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut peer1 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut p0s = spec(32, m3.clone(), NodeId(0));
    let mut pl = PlacementConfig::default();
    pl.rtt_source = RttSource::Probe;
    p0s.config.placement = Some(pl);
    peer0.create_group(Timestamp(0), p0s).unwrap();
    peer1.create_group(Timestamp(0), spec(32, m3.clone(), NodeId(1))).unwrap();
    peer0.propose(Timestamp(1), GroupId(32), Bytes::from_static(b"slot0")).unwrap();
    drive_pair(&mut peer0, NodeId(0), &mut peer1, NodeId(1), GroupId(32));
    let _ = persist_all(&mut peer0, Timestamp(30 * MS));
    assert!(peer0.group_stats(GroupId(32)).unwrap().commit_index >= 1);
    let mut probe_to_n2 = None;
    for _ in 0..20 {
        let Some(dl) = peer0.next_deadline() else { break };
        peer0.handle_timeout(dl).unwrap();
        for a in persist_all(&mut peer0, dl) {
            if let MultiAction::SendBatch(ob) = a
                && ob.to == NodeId(2)
                && ob.class == OutboundClass::Control
                && let Some(f) = ob.frames.into_iter().next()
            {
                probe_to_n2 = Some(f.into_bytes());
            }
        }
        if probe_to_n2.is_some() {
            break;
        }
    }
    let probe_to_n2 = probe_to_n2.expect("Control RttProbe to NodeId(2) with commit_index >= 1");

    let mut obs_msg = MultiShard::new(cfg).unwrap();
    for id in [16u64, 32u64] {
        let mut s = spec(id, m3.clone(), NodeId(2));
        s.role = GroupRole::Observer;
        s.config.follow_interval = Some(Duration::from_millis(100));
        obs_msg.create_group(Timestamp(0), s).unwrap();
    }
    let _ = persist_all(&mut obs_msg, Timestamp(0));
    obs_msg.handle_message(Timestamp(10 * MS), probe_to_n2.clone()).unwrap();
    assert_eq!(obs_msg.group_stats(GroupId(32)).unwrap().commit_index, 0);
    obs_msg.handle_timeout(Timestamp(100 * MS)).unwrap();
    assert_eq!(obs_msg.metrics().observer_polls_deferred, 0);

    // 5) handle_message metrics: malformed_packets, tombstone_drops, unknown_group_messages (`+= 1` -> `*= 1`).
    obs_msg.handle_message(Timestamp(101 * MS), Bytes::from_static(b"bad")).unwrap();
    assert_eq!(obs_msg.metrics().malformed_packets, 1);

    let mut tomb = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    tomb.tombstone_group(GroupId(32));
    tomb.handle_message(Timestamp(1), probe_to_n2.clone()).unwrap();
    assert_eq!(tomb.metrics().tombstone_drops, 1);

    let mut unk = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    unk.handle_message(Timestamp(1), probe_to_n2).unwrap();
    assert_eq!(unk.metrics().unknown_group_messages, 1);
}
