//! Targeted P1 regression tests for `quepaxa-multi` (Multi-H3, Multi-M2..M6).

use std::time::Duration;

use bytes::Bytes;
use quepaxa::{Config, Frame, NodeId, OutboundClass, PlacementConfig, RttSource, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupRole, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId,
    SnapshotBudget, SnapshotBudgetConfig, SnapshotPermitId, SnapshotRequest,
};

const MS: u64 = 1_000_000;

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
    for _ in 0..32 {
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

fn deliver_to(src: &mut MultiShard, to: NodeId, dst: &mut MultiShard, now: &mut u64) {
    for a in drive_persists(src, now) {
        if let MultiAction::SendBatch(ob) = a
            && ob.to == to
        {
            for f in ob.frames {
                dst.handle_message(Timestamp(*now), f.into_bytes()).unwrap();
            }
        }
    }
}

fn drive_cluster(
    a: &mut MultiShard,
    a_id: NodeId,
    b: &mut MultiShard,
    b_id: NodeId,
    gid: GroupId,
    now: &mut u64,
) {
    for _ in 0..16 {
        *now += MS;
        deliver_to(a, b_id, b, now);
        deliver_to(b, a_id, a, now);
        if a.group_stats(gid).unwrap().commit_index >= 1 && b.group_stats(gid).unwrap().commit_index >= 1 {
            break;
        }
    }
}

fn setup_probe_observers(now: &mut u64) -> (MultiShard, MultiShard) {
    let mut tcfg = MultiShardConfig::new(ShardId(0), 1);
    tcfg.max_observer_polls_per_tick = 1;
    let mut obs = MultiShard::new(tcfg).unwrap();
    let mut p0_32 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut pl = PlacementConfig::default();
    pl.rtt_source = RttSource::Probe;
    for id in [16u64, 32u64] {
        let gid = GroupId(id);
        let (mut c0, mut c2) = (cfg_for(0, &[0, 1, 2], gid), cfg_for(2, &[0, 1, 2], gid));
        (c0.placement, c2.placement) = (Some(pl), Some(pl));
        let mut s = GroupSpec::new(gid, c2);
        s.role = GroupRole::Observer;
        obs.create_group(Timestamp(0), s).unwrap();
        let mut p0 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
        p0.create_group(Timestamp(0), GroupSpec::new(gid, c0)).unwrap();
        drive_persists(&mut p0, now);
        drive_persists(&mut obs, now);
        p0.propose(Timestamp(*now + 1), gid, Bytes::from_static(b"s0")).unwrap();
        drive_cluster(&mut p0, NodeId(0), &mut obs, NodeId(2), gid, now);
        if id == 32 {
            p0_32 = p0;
        }
    }
    (obs, p0_32)
}

fn reseal_wire_commit_index(raw: &[u8], commit_index: u64) -> Bytes {
    let mut buf = raw.to_vec();
    buf[32..40].copy_from_slice(&commit_index.to_le_bytes());
    let mut crc = !0u32;
    for &b in buf[0..4].iter().chain(buf[8..].iter()) {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 != 0 { (crc >> 1) ^ 0x82F6_3B78 } else { crc >> 1 };
        }
    }
    buf[4..8].copy_from_slice(&(!crc).to_le_bytes());
    Bytes::from(buf)
}

#[test]
fn multi_h3_requeue_waiter_bypasses_max_waiters_and_updates_same_through_bytes() {
    let req = |g: u64, peer: u32, slot: u64, bytes: u64| SnapshotRequest {
        group: GroupId(g),
        peer: NodeId(peer),
        through: Slot(slot),
        estimated_bytes: bytes,
    };
    // Part A: at max_waiters = 1 with another waiter queued, requeue_waiter pushes to front
    // without silently dropping the active->waiter transfer.
    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig::new(2, 100).with_max_waiters(1));
    let p1 = budget.request(req(1, 1, 10, 60)).unwrap();
    let p2 = budget.request(req(2, 2, 10, 40)).unwrap();
    assert!(budget.request(req(3, 3, 10, 20)).is_none());
    assert_eq!(budget.queued_len(), 1);

    let (ok, woken) = budget.revalidate_or_requeue(p2.id, Slot(15), 80);
    assert!(!ok);
    assert!(woken.is_empty());
    assert_eq!(budget.queued_len(), 2, "requeued transfer must not be dropped at max_waiters");

    let admitted = budget.release(p1.id);
    assert_eq!(admitted.len(), 2);
    assert_eq!(
        (admitted[0].group, admitted[0].through, admitted[0].reserved_bytes),
        (GroupId(2), Slot(15), 80)
    );
    assert_eq!(admitted[1].group, GroupId(3));

    // Part B: same-through waiter already in queue must update estimated_bytes before drain_waiters().
    let mut budget2 = SnapshotBudget::new(SnapshotBudgetConfig::new(2, 100).with_max_waiters(4));
    let q1 = budget2.request(req(1, 1, 10, 60)).unwrap();
    let q2 = budget2.request(req(2, 2, 20, 30)).unwrap();
    assert_eq!((q1.id, q2.id), (SnapshotPermitId(0), SnapshotPermitId(1)));
    assert!(budget2.request(req(2, 2, 20, 30)).is_none());

    // Revalidate q2 at the SAME Slot(20) with actual_bytes = 80 (> 40 remaining beside q1=60).
    let (ok2, woken2) = budget2.revalidate_or_requeue(q2.id, Slot(20), 80);
    assert!(!ok2);
    assert!(woken2.is_empty(), "same-through waiter must update bytes to 80 before drain_waiters");
    assert_eq!(budget2.active_count(), 1);
    let woken3 = budget2.release(q1.id);
    assert_eq!(woken3.len(), 1);
    assert_eq!(woken3[0].reserved_bytes, 80);
}

#[test]
fn multi_m2_promotes_observer_role_and_treats_recovery_as_urgent() {
    // 1) Reconfigured promotes observer -> Voter and demotes removed member -> Observer.
    let g = GroupId(1);
    let mut n0 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut n1 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut c0 = cfg_for(0, &[0], g);
    c0.max_in_flight_slots = 1;
    n0.create_group(Timestamp(0), GroupSpec::new(g, c0)).unwrap();
    let mut c1 = cfg_for(1, &[0], g);
    c1.max_in_flight_slots = 1;
    let mut obs_spec = GroupSpec::new(g, c1);
    obs_spec.role = GroupRole::Observer;
    n1.create_group(Timestamp(0), obs_spec).unwrap();
    assert_eq!(n1.group_stats(g).unwrap().role, GroupRole::Observer);

    let mut now = 1u64;
    drive_persists(&mut n0, &mut now);
    drive_persists(&mut n1, &mut now);

    // Promote NodeId(1) via reconfiguration on leader NodeId(0), commit past window,
    // and drive follow-up polls on n1.
    n0.propose_reconfiguration(Timestamp(now + 1), g, vec![NodeId(0), NodeId(1)], Vec::new()).unwrap();
    drive_persists(&mut n0, &mut now);
    for k in 0..70u32 {
        n0.propose(Timestamp(now + 2 + u64::from(k)), g, Bytes::from(format!("w{k}"))).unwrap();
        drive_persists(&mut n0, &mut now);
    }
    for step in 0..32 {
        now += 60 * MS;
        n1.handle_timeout(Timestamp(now)).unwrap();
        deliver_to(&mut n0, NodeId(1), &mut n1, &mut now);
        deliver_to(&mut n1, NodeId(0), &mut n0, &mut now);
        if n1.group_stats(g).unwrap().role == GroupRole::Voter {
            break;
        }
        assert!(step < 31, "observer NodeId(1) was not promoted to Voter on Reconfigured");
    }

    // 2) install_snapshot promoting is_member false -> true updates role via sync_group_accounting.
    let mut t = 1u64;
    let g_solo = GroupId(3);
    let mut leader = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    leader.create_group(Timestamp(0), GroupSpec::new(g_solo, cfg_for(0, &[0], g_solo))).unwrap();
    drive_persists(&mut leader, &mut t);
    leader.propose_reconfiguration(Timestamp(t + 1), g_solo, vec![NodeId(0), NodeId(2)], Vec::new()).unwrap();
    drive_persists(&mut leader, &mut t);
    for k in 0..70u32 {
        leader.propose(Timestamp(t + 2 + u64::from(k)), g_solo, Bytes::from(format!("s{k}"))).unwrap();
        drive_persists(&mut leader, &mut t);
    }
    let (through, core_state) = leader.group_core_state(g_solo).unwrap();

    let mut obs_joiner = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut jspec = GroupSpec::new(g_solo, cfg_for(2, &[0], g_solo));
    jspec.role = GroupRole::Observer;
    obs_joiner.create_group(Timestamp(0), jspec).unwrap();
    assert_eq!(obs_joiner.group_stats(g_solo).unwrap().role, GroupRole::Observer);
    assert!(obs_joiner.install_snapshot(Timestamp(10), g_solo, through, core_state).unwrap());
    drive_persists(&mut obs_joiner, &mut t);
    assert_eq!(obs_joiner.group_stats(g_solo).unwrap().role, GroupRole::Voter);

    // 3) Observer with pending recovery (has_pending_recovery == true) is treated as urgent.
    let (mut obs_t, mut p0) = setup_probe_observers(&mut t);
    let gid = GroupId(32);
    let mut p1 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    p1.create_group(Timestamp(0), GroupSpec::new(gid, cfg_for(1, &[0, 1, 2], gid))).unwrap();
    drive_persists(&mut p1, &mut t);
    p0.propose(Timestamp(t + 2), gid, Bytes::from_static(b"s1")).unwrap();
    let mut decided_s1 = None;
    for _ in 0..8 {
        t += MS;
        for a in drive_persists(&mut p0, &mut t) {
            if let MultiAction::SendBatch(ob) = a {
                for f in ob.frames {
                    if ob.to == NodeId(1) {
                        p1.handle_message(Timestamp(t), f.into_bytes()).unwrap();
                    } else if ob.to == NodeId(2) && p0.group_stats(gid).unwrap().commit_index >= 2 {
                        decided_s1 = Some(f.into_bytes());
                    }
                }
            }
        }
        deliver_to(&mut p1, NodeId(0), &mut p0, &mut t);
        if decided_s1.is_some() {
            break;
        }
    }
    let pkt = decided_s1.expect("Decided for Slot(1)");
    obs_t.handle_message(Timestamp(t + 1), reseal_wire_commit_index(&pkt, 1)).unwrap();
    assert_eq!(obs_t.group_stats(gid).unwrap().commit_index, 1);
    obs_t.handle_timeout(Timestamp(t + 2_000 * MS)).unwrap();
    assert_eq!(obs_t.metrics().observer_polls_deferred, 0);
}

#[test]
fn multi_m3_propose_during_merge_and_control_exemption() {
    let mut scfg = MultiShardConfig::new(ShardId(0), 1);
    scfg.max_group_outstanding_proposals = 1;
    scfg.max_shard_outstanding_proposals = 1;
    let mut shard = MultiShard::new(scfg).unwrap();
    let (g1, g2) = (GroupId(1), GroupId(2));
    shard.create_group(Timestamp(0), GroupSpec::new(g1, cfg_for(0, &[0, 1, 2], g1))).unwrap();
    shard.create_group(Timestamp(0), GroupSpec::new(g2, cfg_for(0, &[0, 1, 2], g2))).unwrap();
    let mut now = 1u64;
    drive_persists(&mut shard, &mut now);

    shard.propose(Timestamp(now + 1), g1, Bytes::from_static(b"fill")).unwrap();
    // Control ops remain exempt from GroupBusy (g1) and ShardBusy (g2), while still gated by NotMerging.
    assert!(
        shard.propose_reconfiguration(Timestamp(now + 2), g1, vec![NodeId(0), NodeId(1)], Vec::new()).is_ok()
    );
    assert!(
        shard.propose_leader_order(Timestamp(now + 3), g2, vec![NodeId(1), NodeId(0), NodeId(2)]).is_ok()
    );
    drive_persists(&mut shard, &mut now);

    // Put g2 into merge drain (hold g2 in DrainingProposals via an in-flight proposal).
    let mut mcfg = MultiShardConfig::new(ShardId(0), 1);
    mcfg.max_ops_per_group_turn = 16;
    let mut mshard = MultiShard::new(mcfg).unwrap();
    mshard.create_group(Timestamp(0), GroupSpec::new(g1, cfg_for(0, &[0], g1))).unwrap();
    mshard.create_group(Timestamp(0), GroupSpec::new(g2, cfg_for(0, &[0], g2))).unwrap();
    let mut mnow = 1u64;
    drive_persists(&mut mshard, &mut mnow);
    mshard.propose(Timestamp(mnow + 1), g2, Bytes::from_static(b"in-flight")).unwrap();
    mshard.begin_merge_drain(Timestamp(mnow + 2), g2, g1).unwrap();

    assert_eq!(
        mshard.propose(Timestamp(mnow + 3), g2, Bytes::from_static(b"blocked")),
        Err(MultiError::GroupMerging(g2))
    );
    assert_eq!(
        mshard.propose_reconfiguration(Timestamp(mnow + 4), g2, vec![NodeId(0)], Vec::new()),
        Err(MultiError::GroupMerging(g2))
    );
    assert!(
        mshard.propose_during_merge(Timestamp(mnow + 5), g2, Bytes::from_static(b"merge-abort")).is_ok(),
        "propose_during_merge must bypass GroupMerging via Gate::Any"
    );
}

#[test]
fn multi_m4_remove_group_scrubs_outbound_keeps_commit_order_and_exposes_tombstone() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let (g1, g2, g3) = (GroupId(1), GroupId(2), GroupId(3));
    for g in [g1, g2, g3] {
        shard.create_group(Timestamp(0), GroupSpec::new(g, cfg_for(1, &[0, 1, 2], g))).unwrap();
    }
    let mut now = 1u64;
    drive_persists(&mut shard, &mut now);

    assert!(!shard.is_group_tombstoned(g1));
    assert!(!shard.is_group_tombstoned(GroupId(999)));

    // Stage outbound frames to leader NodeId(0) for BOTH g1 and g2 in the same OutboundBatch bucket.
    shard.propose(Timestamp(now + 1), g1, Bytes::from_static(b"drop-me")).unwrap();
    shard.propose(Timestamp(now + 1), g2, Bytes::from_static(b"keep-me")).unwrap();

    // Remove g1 and fence g3 (after staging an outbound frame on g3 too).
    shard.propose(Timestamp(now + 1), g3, Bytes::from_static(b"fence-me")).unwrap();
    shard.remove_group(g1).unwrap();
    shard.fence_group(Timestamp(now + 2), g3).unwrap();
    assert!(shard.is_group_tombstoned(g1));
    shard.tombstone_group(GroupId(42));
    assert!(shard.is_group_tombstoned(GroupId(42)));

    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let sent_groups: Vec<u64> = out
        .iter()
        .filter_map(|a| match a {
            MultiAction::SendBatch(ob) => Some(ob),
            _ => None,
        })
        .flat_map(|ob| ob.frames.iter())
        .filter_map(|f| quepaxa::peek_header(&f.to_bytes()))
        .map(|h| u64::from_le_bytes(h.cluster_id[0..8].try_into().unwrap()))
        .collect();
    assert!(sent_groups.contains(&g2.0), "live group g2 frame must remain: {sent_groups:?}");
    assert!(!sent_groups.contains(&g1.0), "removed group g1 frames must be scrubbed: {sent_groups:?}");
    assert!(!sent_groups.contains(&g3.0), "fenced group g3 frames must be scrubbed: {sent_groups:?}");

    // Causal Commit -> Committed order preserved in detached_actions on remove_group.
    let mut s_order = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g_solo = GroupId(10);
    s_order.create_group(Timestamp(0), GroupSpec::new(g_solo, cfg_for(0, &[0], g_solo))).unwrap();
    let mut t = 1u64;
    drive_persists(&mut s_order, &mut t);
    let pid = s_order.propose(Timestamp(t + 1), g_solo, Bytes::from_static(b"causal")).unwrap();
    let mut p_out = Vec::new();
    s_order.poll_actions(&mut p_out);
    for a in p_out {
        if let MultiAction::Persist(pb) = a {
            s_order.handle_persisted(Timestamp(t + 2), pb.id).unwrap();
        }
    }
    s_order.remove_group(g_solo).unwrap();
    let mut detached = Vec::new();
    s_order.poll_actions(&mut detached);
    let commit_pos = detached
        .iter()
        .position(
            |a| matches!(a, MultiAction::Commit { group, slot, .. } if *group == g_solo && *slot == Slot(0)),
        )
        .expect("detached Commit must be retained");
    let committed_pos = detached
        .iter()
        .position(|a| matches!(a, MultiAction::Committed { group, id, .. } if *group == g_solo && *id == pid))
        .expect("detached Committed must be retained");
    assert!(commit_pos < committed_pos, "Commit must precede Committed: {detached:?}");
}

#[test]
fn multi_m5_m6_compact_noop_unknown_cap_and_bogus_commit_index_guard() {
    // 1) No-op compact_group does not zero durable_bytes_since_compact; real Replace does.
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g = GroupId(1);
    shard.create_group(Timestamp(0), GroupSpec::new(g, cfg_for(0, &[0], g))).unwrap();
    let mut now = 1u64;
    drive_persists(&mut shard, &mut now);
    shard.propose(Timestamp(now + 1), g, Bytes::from_static(b"v1")).unwrap();
    drive_persists(&mut shard, &mut now);
    let bytes_before = shard.group_stats(g).unwrap().durable_bytes_since_compact;
    assert!(bytes_before > 0);
    let (through, cs) = shard.group_core_state(g).unwrap();
    shard.compact_group(Timestamp(now + 2), g, through, cs.clone()).unwrap();
    drive_persists(&mut shard, &mut now);
    assert_eq!(shard.group_stats(g).unwrap().durable_bytes_since_compact, 0);

    // Append another record, then run a no-op compact_group at the same `through` (already compacted).
    shard.propose(Timestamp(now + 3), g, Bytes::from_static(b"v2")).unwrap();
    drive_persists(&mut shard, &mut now);
    let bytes_after_v2 = shard.group_stats(g).unwrap().durable_bytes_since_compact;
    assert!(bytes_after_v2 > 0);
    shard.compact_group(Timestamp(now + 4), g, through, cs).unwrap();
    drive_persists(&mut shard, &mut now);
    assert_eq!(
        shard.group_stats(g).unwrap().durable_bytes_since_compact,
        bytes_after_v2,
        "no-op compact_group must not clear durable_bytes_since_compact"
    );

    // 2) unknown_actions bounded at 1024 (drops oldest on overflow).
    let mut foreign = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g_unk = GroupId(77);
    foreign.create_group(Timestamp(0), GroupSpec::new(g_unk, cfg_for(0, &[0, 1], g_unk))).unwrap();
    let mut fnow = 1u64;
    drive_persists(&mut foreign, &mut fnow);
    foreign.propose(Timestamp(fnow + 1), g_unk, Bytes::from_static(b"pkt")).unwrap();
    let pkt: Frame = drive_persists(&mut foreign, &mut fnow)
        .into_iter()
        .find_map(|a| match a {
            MultiAction::SendBatch(ob) => ob.frames.into_iter().next(),
            _ => None,
        })
        .expect("outbound frame");
    let pkt_bytes = pkt.into_bytes();
    for i in 0..1030u64 {
        let patched = reseal_wire_commit_index(&pkt_bytes, i);
        shard.handle_message(Timestamp(100 + i), patched).unwrap();
    }
    assert_eq!(shard.metrics().unknown_group_messages, 1030);
    let mut polled = Vec::new();
    shard.poll_actions(&mut polled);
    let unk_commits: Vec<u64> = polled
        .into_iter()
        .filter_map(|a| match a {
            MultiAction::UnknownGroupMessage { header, .. } => Some(header.commit_index),
            _ => None,
        })
        .collect();
    assert_eq!(unk_commits.len(), 1024);
    assert_eq!(unk_commits.first().copied(), Some(6));
    assert_eq!(unk_commits.last().copied(), Some(1029));

    // 3) Ignore bogus commit_index = u64::MAX from member and ignore commit_index from non-member.
    let mut onow = 1u64;
    let (mut obs, mut peer0) = setup_probe_observers(&mut onow);
    let dl = peer0.next_deadline().expect("probe deadline");
    peer0.handle_timeout(dl).unwrap();
    let probe_to_2 = drive_persists(&mut peer0, &mut onow)
        .into_iter()
        .find_map(|a| match a {
            MultiAction::SendBatch(ob) if ob.to == NodeId(2) && ob.class == OutboundClass::Control => {
                ob.frames.into_iter().next().map(Frame::into_bytes)
            }
            _ => None,
        })
        .expect("Control RttProbe from member 0 to NodeId(2)");

    // 3a) Member sends bogus commit_index = u64::MAX (> MAX_NEXT_SLOT): ignored.
    obs.handle_message(Timestamp(onow + 1), reseal_wire_commit_index(&probe_to_2, u64::MAX)).unwrap();
    assert_eq!(obs.group_replica_metrics(GroupId(32)).unwrap().messages_rejected, 0);

    // 3b) Non-member NodeId(9) sends valid ReadQuery (is_request) with commit_index = 100: ignored.
    let mut non_mem = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    non_mem.create_group(Timestamp(0), GroupSpec::new(GroupId(32), cfg_for(9, &[2], GroupId(32)))).unwrap();
    drive_persists(&mut non_mem, &mut onow);
    non_mem.read_barrier(Timestamp(onow + 1), GroupId(32)).unwrap();
    let non_mem_query = drive_persists(&mut non_mem, &mut onow)
        .into_iter()
        .find_map(|a| match a {
            MultiAction::SendBatch(ob) if ob.to == NodeId(2) => {
                ob.frames.into_iter().next().map(Frame::into_bytes)
            }
            _ => None,
        })
        .expect("ReadQuery from non-member 9 to NodeId(2)");
    obs.handle_message(Timestamp(onow + 2), reseal_wire_commit_index(&non_mem_query, 100)).unwrap();
    assert_eq!(obs.group_replica_metrics(GroupId(32)).unwrap().messages_rejected, 0);

    // Neither bogus u64::MAX nor non-member commit_index marked GroupId(32) urgent,
    // so once both [16, 32] placement probes are due, one MUST be deferred.
    obs.handle_timeout(Timestamp(onow + 2_000 * MS)).unwrap();
    assert_eq!(obs.metrics().observer_polls_deferred, 1);
}
