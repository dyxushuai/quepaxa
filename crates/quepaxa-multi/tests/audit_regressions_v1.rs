//! Targeted 1.0 audit regression tests for `quepaxa-multi` (split from `audit_regressions.rs`).

use bytes::Bytes;
use quepaxa::{Config, DropReason, Frame, NodeId, Replica, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId, SnapshotBudget,
    SnapshotBudgetConfig, SnapshotRequest, balanced_leader_order, shard_for, shard_for_group,
};

fn spec(gid: GroupId, members: Vec<NodeId>, me: NodeId) -> GroupSpec {
    let cfg = Config::new(gid.to_cluster_id(), me, members, [(gid.0 as u8).wrapping_add(11); 32]);
    GroupSpec::new(gid, cfg)
}

fn drain_all(shard: &mut MultiShard, now: Timestamp) -> Vec<MultiAction> {
    let mut all = Vec::new();
    let mut buf = Vec::new();
    loop {
        buf.clear();
        shard.poll_actions(&mut buf);
        if buf.is_empty() {
            break;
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
    all
}

fn crc32c_chunks(chunks: &[&[u8]]) -> u32 {
    const POLY: u32 = 0x82F6_3B78;
    let mut c = !0u32;
    for chunk in chunks {
        for &b in *chunk {
            c ^= u32::from(b);
            for _ in 0..8 {
                c = if c & 1 != 0 { (c >> 1) ^ POLY } else { c >> 1 };
            }
        }
    }
    !c
}

fn encode_corrupt_entries_packet(cluster_id: [u8; 16], from: NodeId, to: NodeId, commit_index: u64) -> Bytes {
    let mut out = Vec::new();
    out.extend_from_slice(b"QP");
    out.push(5); // WIRE_VERSION
    out.push(2 << 2); // OutboundClass::Bulk, non-broadcast
    out.extend_from_slice(&0u32.to_le_bytes()); // CRC placeholder
    out.extend_from_slice(&cluster_id);
    out.extend_from_slice(&from.0.to_le_bytes());
    out.extend_from_slice(&to.0.to_le_bytes());
    out.extend_from_slice(&commit_index.to_le_bytes());
    out.extend_from_slice(&1u64.to_le_bytes()); // from_incarnation
    out.extend_from_slice(&1u16.to_le_bytes()); // msg_count

    // Sub-message: KIND_ENTRIES (5), sub_flags (0), sub_len (patched below)
    out.push(5);
    out.push(0);
    let len_pos = out.len();
    out.extend_from_slice(&0u32.to_le_bytes());
    let body_start = out.len();

    // Body::Entries { first: Slot(0), proposals: [Proposal], content: [] }
    out.extend_from_slice(&0u64.to_le_bytes()); // first = Slot(0)
    out.extend_from_slice(&1u32.to_le_bytes()); // proposals.len() = 1
    out.extend_from_slice(&1u64.to_le_bytes()); // priority = 1
    out.extend_from_slice(&from.0.to_le_bytes()); // key.origin
    out.extend_from_slice(&1u64.to_le_bytes()); // key.incarnation
    out.extend_from_slice(&0u64.to_le_bytes()); // key.seq
    let bad_batch = b"garbage";
    out.extend_from_slice(&(bad_batch.len() as u32).to_le_bytes());
    out.extend_from_slice(bad_batch);
    out.extend_from_slice(&0u32.to_le_bytes()); // content.len() = 0

    let sub_len = (out.len() - body_start) as u32;
    out[len_pos..len_pos + 4].copy_from_slice(&sub_len.to_le_bytes());
    let crc = crc32c_chunks(&[&out[0..4], &out[8..]]);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    Bytes::from(out)
}

#[test]
fn handle_storage_failed_and_fence_all_purge_pending_persists_and_clear_outbound() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let (g1, g2) = (GroupId(1), GroupId(2));
    shard.create_group(Timestamp(0), spec(g1, vec![NodeId(0)], NodeId(0))).unwrap();
    shard.create_group(Timestamp(0), spec(g2, vec![NodeId(0)], NodeId(0))).unwrap();
    let _ = drain_all(&mut shard, Timestamp(0));

    let p1 = shard.propose(Timestamp(1), g1, Bytes::from_static(b"p1")).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let b1 = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };

    let p2 = shard.propose(Timestamp(2), g1, Bytes::from_static(b"p2")).unwrap();
    let _ = shard.propose(Timestamp(2), g2, Bytes::from_static(b"q1")).unwrap();
    shard.handle_storage_failed(Timestamp(3), b1).unwrap();
    assert!(shard.group_stats(g1).unwrap().fenced);

    out.clear();
    shard.poll_actions(&mut out);
    let mut g2_batches = Vec::new();
    for a in &out {
        if let MultiAction::Persist(pb) = a {
            assert!(
                pb.groups.iter().all(|gp| gp.group != g1),
                "fenced group g1 must not remain in pending persist batches"
            );
            g2_batches.push(pb.id);
        }
    }
    assert_eq!(g2_batches.len(), 1);
    assert!(out.contains(&MultiAction::Dropped { group: g1, id: p1, reason: DropReason::Fenced }));
    assert!(out.contains(&MultiAction::Dropped { group: g1, id: p2, reason: DropReason::Fenced }));
    for bid in g2_batches {
        shard.handle_persisted(Timestamp(4), bid).unwrap();
    }
    let _ = drain_all(&mut shard, Timestamp(5));
    assert_eq!(shard.group_emitted_index(g2), Some(1));

    let mut shard2 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    for g in [g1, g2] {
        shard2.create_group(Timestamp(0), spec(g, vec![NodeId(0), NodeId(1)], NodeId(0))).unwrap();
    }
    let _ = drain_all(&mut shard2, Timestamp(1));

    let _ = shard2.propose(Timestamp(2), g1, Bytes::from_static(b"s1")).unwrap();
    out.clear();
    shard2.poll_actions(&mut out);
    let b_s1 = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };
    shard2.handle_persisted(Timestamp(3), b_s1).unwrap();

    let _ = shard2.propose(Timestamp(3), g2, Bytes::from_static(b"pending")).unwrap();
    let unknown_pkt = encode_corrupt_entries_packet(GroupId(999).to_cluster_id(), NodeId(1), NodeId(0), 1);
    shard2.handle_message(Timestamp(3), unknown_pkt).unwrap();

    shard2.fence_all(Timestamp(4));
    assert!(shard2.group_stats(g1).unwrap().fenced);
    assert!(shard2.group_stats(g2).unwrap().fenced);

    out.clear();
    shard2.poll_actions(&mut out);
    assert!(!out.iter().any(|a| matches!(a, MultiAction::Persist(_))));
    assert!(!out.iter().any(|a| matches!(a, MultiAction::SendBatch(_))));
    assert!(!out.iter().any(|a| matches!(a, MultiAction::UnknownGroupMessage { .. })));
}

#[test]
fn corrupt_decided_batch_internally_fences_idle_group_and_gates_persisted_sends() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g1 = GroupId(1);
    let g1_spec = spec(g1, vec![NodeId(0), NodeId(1)], NodeId(0));

    let mut boot = Replica::bootstrap(g1_spec.config.clone(), Timestamp(0)).unwrap();
    let mut ra = Vec::new();
    boot.poll_actions(&mut ra);
    let quepaxa::Action::Persist { records, .. } = ra.remove(0) else { panic!("expected Persist") };
    let durable: Vec<Bytes> = records.into_iter().map(Frame::into_bytes).collect();

    shard.recover_group(Timestamp(0), g1_spec, durable).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let b0 = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };
    assert_eq!(shard.group_stats(g1).unwrap().outstanding_proposals, 0);
    assert!(!shard.group_stats(g1).unwrap().fenced);

    let cluster_id = shard.group_wire_cluster_id(g1).unwrap();
    let pkt = encode_corrupt_entries_packet(cluster_id, NodeId(1), NodeId(0), 1);
    shard.handle_message(Timestamp(1), pkt).unwrap();

    assert!(shard.group_stats(g1).unwrap().fenced);
    assert_eq!(shard.group_replica_metrics(g1).unwrap().corrupt_batches, 1);
    assert_eq!(shard.propose(Timestamp(2), g1, Bytes::from_static(b"after")), Err(MultiError::Fenced));

    shard.handle_persisted(Timestamp(3), b0).unwrap();
    out.clear();
    shard.poll_actions(&mut out);
    assert!(
        !out.iter().any(|a| matches!(a, MultiAction::SendBatch(_))),
        "internally fenced group must not release entry.then sends"
    );
    assert!(!out.iter().any(|a| matches!(a, MultiAction::Commit { .. })));
}

#[test]
fn remove_group_preserves_staged_terminal_actions_in_detached_actions() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let (g1, g2) = (GroupId(11), GroupId(12));
    for g in [g1, g2] {
        shard.create_group(Timestamp(0), spec(g, vec![NodeId(0)], NodeId(0))).unwrap();
    }
    let _ = drain_all(&mut shard, Timestamp(0));

    let p1 = shard.propose(Timestamp(1), g1, Bytes::from_static(b"ok")).unwrap();
    let mut out = Vec::new();
    shard.poll_actions(&mut out);
    let b1 = match &out[0] {
        MultiAction::Persist(pb) => pb.id,
        other => panic!("expected Persist, got {other:?}"),
    };
    shard.handle_persisted(Timestamp(2), b1).unwrap();
    let r1 = shard.read_barrier(Timestamp(2), g1).unwrap();
    let p2 = shard.propose(Timestamp(3), g1, Bytes::from_static(b"drop")).unwrap();
    shard.fence_group(Timestamp(3), g1).unwrap();
    shard.remove_group(g1).unwrap();

    let _ = shard.begin_split(Timestamp(4), g2, GroupId(13), Bytes::from_static(b"sp")).unwrap();
    shard.fence_group(Timestamp(4), g2).unwrap();
    shard.remove_group(g2).unwrap();

    assert!(!shard.is_idle());
    out.clear();
    shard.poll_actions(&mut out);
    assert!(out.contains(&MultiAction::Committed { group: g1, id: p1, slot: Slot(0) }));
    assert!(out.contains(&MultiAction::ReadReady { group: g1, id: r1, slot: Slot(0) }));
    assert!(out.contains(&MultiAction::Dropped { group: g1, id: p2, reason: DropReason::Fenced }));
    assert!(out.contains(&MultiAction::SplitAborted {
        parent: g2,
        child: GroupId(13),
        reason: DropReason::Fenced,
    }));
    assert!(!out.iter().any(|a| matches!(a, MultiAction::Commit { .. })));
    assert!(shard.is_idle());
}

#[test]
fn balanced_leader_order_shard_for_budget_overflow_and_group_helpers() {
    let gid = GroupId(1u64 << 32);
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    assert_eq!(balanced_leader_order(gid, &members), vec![NodeId(2), NodeId(3), NodeId(1)]);

    let mut z = gid.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    for num_shards in [3usize, 5, 7, 16] {
        let want = (z % (num_shards as u64)) as usize;
        assert_eq!(shard_for(gid.to_cluster_id(), num_shards), want);
        assert_eq!(shard_for_group(gid, num_shards), want);
    }

    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig::new(2, u64::MAX));
    let p1 = budget
        .request(SnapshotRequest {
            group: GroupId(1),
            peer: NodeId(1),
            through: Slot(1),
            estimated_bytes: 100,
        })
        .unwrap();
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(2),
                peer: NodeId(1),
                through: Slot(1),
                estimated_bytes: u64::MAX,
            })
            .is_none()
    );
    assert_eq!(budget.active_count(), 1);
    let _ = budget.release(p1.id);

    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g1 = GroupId(1);
    assert_eq!(shard.group_incarnation(g1), None);
    assert_eq!(shard.can_install_snapshot(g1, Slot(0), &[]), Err(MultiError::UnknownGroup(g1)));

    shard.create_group(Timestamp(0), spec(g1, vec![NodeId(0)], NodeId(0))).unwrap();
    assert!(shard.group_incarnation(g1).is_some());
    let _ = drain_all(&mut shard, Timestamp(0));
    let _ = shard.propose(Timestamp(1), g1, Bytes::from_static(b"v")).unwrap();
    let _ = drain_all(&mut shard, Timestamp(2));

    let (through, core_state) = shard.group_core_state(g1).unwrap();
    assert!(shard.can_install_snapshot(g1, through, &core_state).is_ok());

    let cluster_id = shard.group_wire_cluster_id(g1).unwrap();
    let rej_pkt = encode_corrupt_entries_packet(cluster_id, NodeId(99), NodeId(0), 999_999);
    let rej_before = shard.group_replica_metrics(g1).unwrap().messages_rejected;
    shard.handle_message(Timestamp(3), rej_pkt).unwrap();
    assert_eq!(shard.group_replica_metrics(g1).unwrap().messages_rejected, rej_before + 1);
    assert!(!shard.group_stats(g1).unwrap().fenced);

    shard.fence_group(Timestamp(4), g1).unwrap();
    assert_eq!(shard.can_install_snapshot(g1, through, &core_state), Err(MultiError::Fenced));
}

#[test]
fn cancel_group_waiters_wakes_unblocked_tail_in_fifo_order() {
    let mut budget = SnapshotBudget::new(SnapshotBudgetConfig::new(2, 100));
    let active = budget
        .request(SnapshotRequest {
            group: GroupId(1),
            peer: NodeId(1),
            through: Slot(1),
            estimated_bytes: 50,
        })
        .unwrap();
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(2),
                peer: NodeId(2),
                through: Slot(1),
                estimated_bytes: 80,
            })
            .is_none()
    );
    assert!(
        budget
            .request(SnapshotRequest {
                group: GroupId(3),
                peer: NodeId(3),
                through: Slot(1),
                estimated_bytes: 40,
            })
            .is_none()
    );
    let woken = budget.cancel_group_waiters(GroupId(2));
    assert_eq!(woken.len(), 1);
    assert_eq!(woken[0].group, GroupId(3));
    assert_eq!((budget.active_count(), budget.inflight_bytes(), budget.queued_len()), (2, 90, 0));
    assert!(budget.release(active.id).is_empty());
    assert!(budget.release(woken[0].id).is_empty());
    assert_eq!((budget.active_count(), budget.inflight_bytes(), budget.queued_len()), (0, 0, 0));
}
