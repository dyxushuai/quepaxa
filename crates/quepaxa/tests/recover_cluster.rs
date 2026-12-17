//! Black-box acceptance tests for offline disaster recovery (`Replica::recover_new_cluster`).

mod common;

use std::collections::BTreeMap;

use bytes::Bytes;
use common::{T0, drain, msg, settle};
use quepaxa::{
    Action, Config, Error, Frame, Input, NodeId, PersistId, PersistMode, PlacementConfig, ProposalId,
    Replica, Slot, Timestamp,
};

const T1: Timestamp = Timestamp(1_000_000);

type CommittedSlot = (Slot, Vec<(NodeId, ProposalId, Bytes)>);

fn mk_cfg(cluster_id: [u8; 16], id: u32, members: &[u32], leader_order: &[u32]) -> Config {
    let mut cfg = Config::new(
        cluster_id,
        NodeId(id),
        members.iter().copied().map(NodeId).collect(),
        [id as u8 + 7; 32],
    );
    cfg.leader_order = leader_order.iter().copied().map(NodeId).collect();
    cfg
}

/// Runs a cluster of replicas (indexed by position in `members`) until the network is quiet,
/// returning all committed `(slot, entries)` observed on position 0.
fn drive_cluster(
    replicas: &mut [Replica],
    disks: &mut [Vec<Bytes>],
    members: &[u32],
    now: Timestamp,
) -> Vec<CommittedSlot> {
    let idx_of: BTreeMap<usize, usize> =
        members.iter().enumerate().map(|(pos, &id)| (id as usize, pos)).collect();
    let mut net: Vec<(usize, Input)> = Vec::new();
    let mut committed = Vec::new();

    for (pos, r) in replicas.iter_mut().enumerate() {
        for a in drain(r) {
            handle_action(pos, a, r, &mut disks[pos], &mut net, &mut committed);
        }
    }

    let mut steps = 0usize;
    while !net.is_empty() {
        steps += 1;
        assert!(steps < 50_000, "cluster failed to settle");
        let (to_id, input) = net.remove(0);
        let Some(&pos) = idx_of.get(&to_id) else { continue };
        replicas[pos].handle(now, input).unwrap();
        let actions = drain(&mut replicas[pos]);
        for a in actions {
            handle_action(pos, a, &mut replicas[pos], &mut disks[pos], &mut net, &mut committed);
        }
    }
    committed
}

fn handle_action(
    pos: usize,
    action: Action,
    replica: &mut Replica,
    disk: &mut Vec<Bytes>,
    net: &mut Vec<(usize, Input)>,
    committed: &mut Vec<CommittedSlot>,
) {
    match action {
        Action::Persist { id, records, then, mode } => {
            if mode.is_replace() {
                disk.clear();
            }
            disk.extend(records.into_iter().map(Frame::into_bytes));
            net.extend(then.into_iter().map(msg));
            replica.handle(T1, Input::Persisted(id)).unwrap();
            for a in drain(replica) {
                handle_action(pos, a, replica, disk, net, committed);
            }
        }
        Action::Send(out) => net.push(msg(out)),
        Action::Commit { slot, entries, .. } if pos == 0 => {
            let items = entries.into_iter().map(|e| (e.origin, e.id, e.payload)).collect();
            committed.push((slot, items));
        }
        _ => {}
    }
}

/// Builds a settled 3-node cluster (`[0, 1, 2]`), commits an entry and a leader-order change
/// (advancing `epoch > 0`), compacts through the last emitted slot, and returns
/// `(through, core_state, sample_wire_packet)`.
fn build_old_cluster_checkpoint() -> (Slot, Bytes, Bytes) {
    let old_cid = *b"old-cluster-0001";
    let members = [0u32, 1, 2];
    let mut replicas: Vec<Replica> = members
        .iter()
        .map(|&id| Replica::bootstrap(mk_cfg(old_cid, id, &members, &members), T0).unwrap())
        .collect();
    let mut disks = vec![Vec::new(); members.len()];
    drive_cluster(&mut replicas, &mut disks, &members, T0);

    let p0 = replicas[0].propose(T0, Bytes::from_static(b"old-entry-0")).unwrap();
    assert_eq!(p0, ProposalId(0));
    drive_cluster(&mut replicas, &mut disks, &members, T0);

    // Node 1 proposes the leader-order change and drives 70 slots past `LAG` (64) so
    // `epoch` advances to 1 while `NodeId(0)` only ever committed `(NodeId(0), 1, ProposalId(0))`.
    replicas[1].propose_leader_order(T0, vec![NodeId(2), NodeId(0), NodeId(1)]).unwrap();
    drive_cluster(&mut replicas, &mut disks, &members, T0);
    for k in 0..70u32 {
        if replicas[0].metrics().epoch >= 1 {
            break;
        }
        replicas[1].propose(T0, Bytes::from(format!("epoch-advance-{k}"))).unwrap();
        drive_cluster(&mut replicas, &mut disks, &members, T0);
    }
    assert!(replicas[0].metrics().epoch >= 1, "expected epoch > 0 before recovery");

    // Capture a valid Wire v4 packet from the old cluster for cross-cluster rejection checks.
    replicas[2].propose(T0, Bytes::from_static(b"old-wire-sample")).unwrap();
    let mut sample_wire = None;
    for a in drain(&mut replicas[2]) {
        if let Action::Send(out) = a {
            sample_wire = Some(out.frame.clone().into_bytes());
        } else if let Action::Persist { id, records, then, mode } = a {
            if mode.is_replace() {
                disks[2].clear();
            }
            disks[2].extend(records.into_iter().map(Frame::into_bytes));
            if let Some(out) = then.first() {
                sample_wire = Some(out.frame.clone().into_bytes());
            }
            replicas[2].handle(T0, Input::Persisted(id)).unwrap();
        }
    }
    drive_cluster(&mut replicas, &mut disks, &members, T0);

    let through = Slot(replicas[0].emitted_index() - 1);
    let cs = replicas[0].core_state();
    replicas[0].compact(T0, through, cs.clone()).unwrap();
    settle(&mut replicas[0], &mut disks[0]);

    (through, cs, sample_wire.expect("old cluster produced a wire packet"))
}

#[test]
fn recover_new_cluster_rejects_invalid_configs_corrupt_state_and_mismatched_through() {
    let (through, old_cs, _) = build_old_cluster_checkpoint();
    let new_cid = *b"new-cluster-0002";

    // Matching cluster_id must fail with InvalidConfig.
    let same_cid_cfg = mk_cfg(*b"old-cluster-0001", 10, &[10, 11, 12], &[10, 11, 12]);
    assert!(matches!(
        Replica::recover_new_cluster(same_cid_cfg, through, old_cs.clone(), T1),
        Err(Error::InvalidConfig(_))
    ));

    // Invalid new_cfg (empty members, duplicate members, mismatched leader_order) -> InvalidMembership.
    let mut empty_members = mk_cfg(new_cid, 10, &[10, 11], &[10, 11]);
    empty_members.members.clear();
    assert!(matches!(
        Replica::recover_new_cluster(empty_members, through, old_cs.clone(), T1),
        Err(Error::InvalidMembership(_))
    ));

    let dup_members = mk_cfg(new_cid, 10, &[10, 10, 11], &[10, 10, 11]);
    assert!(matches!(
        Replica::recover_new_cluster(dup_members, through, old_cs.clone(), T1),
        Err(Error::InvalidMembership(_))
    ));

    let bad_order = mk_cfg(new_cid, 10, &[10, 11, 12], &[10, 11]);
    assert!(matches!(
        Replica::recover_new_cluster(bad_order, through, old_cs.clone(), T1),
        Err(Error::InvalidMembership(_))
    ));

    // Corrupt / empty / truncated old_core_state -> InvalidCoreState.
    let valid_cfg = mk_cfg(new_cid, 10, &[10, 11, 12], &[10, 11, 12]);
    for bad in [Bytes::new(), Bytes::from_static(b"not-a-core-state"), old_cs.slice(..old_cs.len() / 2)] {
        assert_eq!(
            Replica::recover_new_cluster(valid_cfg.clone(), through, bad, T1).err(),
            Some(Error::InvalidCoreState)
        );
    }
    let mut flipped = old_cs.to_vec();
    flipped[0] ^= 0x01; // corrupt version byte
    assert_eq!(
        Replica::recover_new_cluster(valid_cfg.clone(), through, Bytes::from(flipped), T1).err(),
        Some(Error::InvalidCoreState)
    );

    // `through` overflow (`u64::MAX` and `> MAX_SLOT`) -> InvalidCoreState.
    assert_eq!(
        Replica::recover_new_cluster(valid_cfg.clone(), Slot(u64::MAX), old_cs.clone(), T1).err(),
        Some(Error::InvalidCoreState)
    );
    let above_max_slot = u64::MAX - (1 << 32);
    assert_eq!(
        Replica::recover_new_cluster(valid_cfg.clone(), Slot(above_max_slot), old_cs.clone(), T1).err(),
        Some(Error::InvalidCoreState)
    );

    // Mismatched `through + 1 != old_state.next` -> InvalidCoreState.
    let lower_through = Slot(through.0.saturating_sub(1));
    assert_eq!(
        Replica::recover_new_cluster(valid_cfg.clone(), lower_through, old_cs.clone(), T1).err(),
        Some(Error::InvalidCoreState)
    );
    assert_eq!(
        Replica::recover_new_cluster(valid_cfg, Slot(through.0 + 1), old_cs, T1).err(),
        Some(Error::InvalidCoreState)
    );
}

#[test]
fn cross_topology_recovery_resets_schedule_preserves_dedup_commits_at_next_and_restarts() {
    let (through, old_cs, old_wire_pkt) = build_old_cluster_checkpoint();
    let expected_next = through.0 + 1;

    // Recover from `[0, 1, 2]` (epoch >= 1) into a 4-node cluster `[0, 10, 11, 12]`
    // with a different `leader_order` (`[11, 12, 10, 0]`). Node 0 survives to verify `dedup`
    // observability through `Action::Commit`.
    let new_cid = *b"new-cluster-0002";
    let new_members = [0u32, 10, 11, 12];
    let new_order = [11u32, 12, 10, 0];

    let mut replicas: Vec<Replica> = new_members
        .iter()
        .map(|&id| {
            let mut cfg = mk_cfg(new_cid, id, &new_members, &new_order);
            cfg.placement = Some(PlacementConfig::default());
            Replica::recover_new_cluster(cfg, through, old_cs.clone(), T1).unwrap()
        })
        .collect();

    let mut disks = vec![Vec::new(); new_members.len()];

    for (pos, r) in replicas.iter_mut().enumerate() {
        let expected_inc = if new_members[pos] == 0 { 2 } else { 1 };
        assert_eq!(r.incarnation(), expected_inc, "node {} incarnation", new_members[pos]);
        assert_eq!(r.commit_index(), expected_next);
        assert_eq!(r.emitted_index(), expected_next);
        assert_eq!(r.metrics().epoch, 0, "schedule epoch must reset to 0");
        let expected_pos = new_order.iter().position(|&id| id == new_members[pos]).unwrap() as u64;
        assert_eq!(r.metrics().leader_position, expected_pos);

        let mut actions = drain(r);
        assert_eq!(actions.len(), 1);
        match actions.pop().unwrap() {
            Action::Persist { id: PersistId(0), records, then, mode: PersistMode::Replace } => {
                assert!(then.is_empty());
                assert_eq!(records.len(), 3, "must emit Genesis + Incarnation + Compacted");
                disks[pos].extend(records.into_iter().map(Frame::into_bytes));
                r.handle(T1, Input::Persisted(PersistId(0))).unwrap();
                assert!(drain(r).is_empty());
            }
            other => panic!("expected Persist(0, replace: true), got {other:?}"),
        }
    }

    // Old-cluster packets must be rejected due to `cluster_id` mismatch.
    let rejected_before = replicas[0].metrics().messages_rejected;
    replicas[0].handle(T1, Input::Message(old_wire_pkt)).unwrap();
    let _ = drain(&mut replicas[0]);
    assert_eq!(replicas[0].metrics().messages_rejected, rejected_before + 1);

    // Node 0 recovered at `incarnation = 2`, so `ProposalId(0)` and `ProposalId(1)` must NOT
    // collide with old `(NodeId(0), 1, ProposalId(0))` in `dedup`; both must commit cleanly.
    let w0 = replicas[0].propose(T1, Bytes::from_static(b"rec-write-0")).unwrap();
    let mut r0_initial = drain(&mut replicas[0]);
    let w1 = replicas[0].propose(T1, Bytes::from_static(b"rec-write-1")).unwrap();
    r0_initial.extend(drain(&mut replicas[0]));
    assert_eq!((w0, w1), (ProposalId(0), ProposalId(1)));

    // Drive the cluster while also verifying `Action::Committed` is emitted for both writes.
    let idx_of: BTreeMap<usize, usize> =
        new_members.iter().enumerate().map(|(p, &id)| (id as usize, p)).collect();
    let mut net: Vec<(usize, Input)> = Vec::new();
    let mut committed = Vec::new();
    let mut acked_ids = Vec::new();
    for (p, r) in replicas.iter_mut().enumerate() {
        let acts = if p == 0 { std::mem::take(&mut r0_initial) } else { drain(r) };
        for a in acts {
            if p == 0
                && let Action::Committed { id, .. } = a
            {
                acked_ids.push(id);
            }
            handle_action(p, a, r, &mut disks[p], &mut net, &mut committed);
        }
    }
    let mut steps = 0usize;
    while !net.is_empty() {
        steps += 1;
        assert!(steps < 50_000, "cluster failed to settle");
        let (to_id, input) = net.remove(0);
        let Some(&p) = idx_of.get(&to_id) else { continue };
        replicas[p].handle(T1, input).unwrap();
        for a in drain(&mut replicas[p]) {
            if p == 0
                && let Action::Committed { id, .. } = a
            {
                acked_ids.push(id);
            }
            handle_action(p, a, &mut replicas[p], &mut disks[p], &mut net, &mut committed);
        }
    }
    assert!(
        committed.iter().all(|(slot, _)| slot.0 >= expected_next),
        "commits must start at through + 1 ({expected_next}): {committed:?}"
    );
    let delivered: Vec<Bytes> =
        committed.iter().flat_map(|(_, es)| es.iter().map(|(_, _, p)| p.clone())).collect();
    assert!(delivered.iter().any(|p| p.as_ref() == b"rec-write-0"), "missing rec-write-0: {delivered:?}");
    assert!(delivered.iter().any(|p| p.as_ref() == b"rec-write-1"), "missing rec-write-1: {delivered:?}");
    assert_eq!(acked_ids, vec![ProposalId(0), ProposalId(1)], "both proposals must emit Committed");
    assert!(
        replicas[2].metrics().fast_path_decisions >= 1,
        "new leader (NodeId(11) at index 2) must drive epoch 0 fast path"
    );

    // Recovering `replicas[0]`'s `core_state()` a second time proves `dedup` survived across the
    // first recovery and advances `NodeId(0)` cleanly to `incarnation == 3`.
    let r0_through = Slot(replicas[0].emitted_index() - 1);
    let r0_cs = replicas[0].core_state();
    let third_cid = *b"third-cluster-03";
    let mut third =
        Replica::recover_new_cluster(mk_cfg(third_cid, 0, &[0], &[0]), r0_through, r0_cs, T1).unwrap();
    assert_eq!(third.incarnation(), 3);
    assert_eq!(third.commit_index(), r0_through.0 + 1);
    assert_eq!(third.emitted_index(), r0_through.0 + 1);
    let _ = drain(&mut third);

    // Restart node 2 (`NodeId(11)`) via `Replica::new` from its persisted records and commit
    // another entry across the cluster.
    let next_before_restart = replicas[2].emitted_index();
    let mut restarted =
        Replica::new(mk_cfg(new_cid, 11, &new_members, &new_order), disks[2].clone(), T1).unwrap();
    assert_eq!(restarted.incarnation(), 2);
    assert_eq!(restarted.commit_index(), next_before_restart);
    assert_eq!(restarted.emitted_index(), next_before_restart);
    let restart_actions = drain(&mut restarted);
    assert!(
        restart_actions
            .iter()
            .any(|a| matches!(a, Action::Persist { id: PersistId(0), mode, .. } if !mode.is_replace())),
        "expected Persist(0, Append) on restart, got: {restart_actions:?}"
    );
    for a in restart_actions {
        if let Action::Persist { id, records, mode, .. } = a {
            if mode.is_replace() {
                disks[2].clear();
            }
            disks[2].extend(records.into_iter().map(Frame::into_bytes));
            restarted.handle(T1, Input::Persisted(id)).unwrap();
        }
    }
    let _ = drain(&mut restarted);

    replicas[2] = restarted;
    replicas[2].propose(T1, Bytes::from_static(b"post-restart-entry")).unwrap();
    let post_restart = drive_cluster(&mut replicas, &mut disks, &new_members, T1);
    assert!(
        post_restart.iter().any(|(s, es)| s.0 >= next_before_restart
            && es.iter().any(|(_, _, p)| p.as_ref() == b"post-restart-entry")),
        "restarted replica must commit post-restart entries: {post_restart:?}"
    );
}

#[test]
fn disjoint_topology_recovery_commits_and_restarts_from_replace_checkpoint() {
    let (through, old_cs, _) = build_old_cluster_checkpoint();
    let expected_next = through.0 + 1;

    // Completely disjoint member IDs and larger cluster size (3 -> 5).
    let new_cid = *b"disjoint-new-003";
    let new_members = [10u32, 11, 12, 13, 14];
    let new_order = [14u32, 13, 12, 11, 10];
    let mut replicas: Vec<Replica> = new_members
        .iter()
        .map(|&id| {
            Replica::recover_new_cluster(
                mk_cfg(new_cid, id, &new_members, &new_order),
                through,
                old_cs.clone(),
                T1,
            )
            .unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); new_members.len()];

    // Persist the initial `replace: true` checkpoint on node 14 and restart directly from those
    // two records before any new proposals, verifying `Replica::new` boots cleanly from them.
    let init_actions = drain(&mut replicas[4]);
    let checkpoint_disk = match init_actions.into_iter().next().unwrap() {
        Action::Persist { id: PersistId(0), records, mode, .. } if mode.is_replace() => {
            assert_eq!(records.len(), 3);
            records.into_iter().map(Frame::into_bytes).collect::<Vec<_>>()
        }
        other => panic!("unexpected action: {other:?}"),
    };
    replicas[4] =
        Replica::new(mk_cfg(new_cid, 14, &new_members, &new_order), checkpoint_disk.clone(), T1).unwrap();
    assert_eq!(replicas[4].incarnation(), 2);
    assert_eq!(replicas[4].commit_index(), expected_next);
    assert_eq!(replicas[4].emitted_index(), expected_next);
    disks[4] = checkpoint_disk;

    drive_cluster(&mut replicas, &mut disks, &new_members, T1);
    replicas[4].propose(T1, Bytes::from_static(b"disjoint-slot")).unwrap();
    let committed = drive_cluster(&mut replicas, &mut disks, &new_members, T1);
    assert!(
        committed
            .iter()
            .any(|(s, es)| *s == Slot(expected_next)
                && es.iter().any(|(_, _, p)| p.as_ref() == b"disjoint-slot")),
        "expected commit at Slot({expected_next}), got {committed:?}"
    );
}

#[test]
fn reused_node_id_across_multiple_old_incarnations_commits_without_dedup_collision_or_busy_leak() {
    let old_cid = *b"multi-inc-old-01";
    let mut cfg = mk_cfg(old_cid, 0, &[0], &[0]);
    cfg.max_outstanding_proposals = 4;

    let mut disk = Vec::new();
    let mut r = Replica::bootstrap(cfg.clone(), T0).unwrap();
    settle(&mut r, &mut disk);

    // Commit entries across 5 incarnations (> INCARNATIONS_KEPT = 4) so `dedup` retains 2..=5.
    for inc in 1u64..=5 {
        if inc > 1 {
            r = Replica::new(cfg.clone(), disk.clone(), T0).unwrap();
            settle(&mut r, &mut disk);
        }
        assert_eq!(r.incarnation(), inc);
        r.propose(T0, Bytes::from(format!("old-inc-{inc}"))).unwrap();
        settle(&mut r, &mut disk);
    }

    let through = Slot(r.emitted_index() - 1);
    let old_cs = r.core_state();

    let mut new_cfg = mk_cfg(*b"multi-inc-new-02", 0, &[0], &[0]);
    new_cfg.max_outstanding_proposals = 4;
    let mut rec = Replica::recover_new_cluster(new_cfg, through, old_cs, T1).unwrap();
    assert_eq!(rec.incarnation(), 6);

    let mut rec_disk = Vec::new();
    settle(&mut rec, &mut rec_disk);

    // Propose 8 writes in two waves (> max_outstanding_proposals = 4) and assert every single
    // write commits with zero silent drops and zero `Error::Busy` leaks.
    let mut committed_payloads = Vec::new();
    let mut committed_ids = Vec::new();
    for wave in 0..2u64 {
        let mut wave_actions = Vec::new();
        for k in 0..4u64 {
            let idx = wave * 4 + k;
            let pid = rec.propose(T1, Bytes::from(format!("post-rec-{idx}"))).unwrap();
            assert_eq!(pid, ProposalId(idx));
            wave_actions.extend(drain(&mut rec));
        }
        let mut persist_ids = Vec::new();
        for a in wave_actions {
            if let Action::Persist { id, records, mode, .. } = a {
                if mode.is_replace() {
                    rec_disk.clear();
                }
                rec_disk.extend(records.into_iter().map(Frame::into_bytes));
                persist_ids.push(id);
            } else if let Action::Commit { entries, .. } = a {
                committed_payloads.extend(entries.into_iter().map(|e| e.payload));
            } else if let Action::Committed { id, .. } = a {
                committed_ids.push(id);
            }
        }
        if let Some(&last_id) = persist_ids.last() {
            rec.handle(T1, Input::Persisted(last_id)).unwrap();
        }
        for a in settle(&mut rec, &mut rec_disk) {
            if let Action::Commit { entries, .. } = a {
                committed_payloads.extend(entries.into_iter().map(|e| e.payload));
            } else if let Action::Committed { id, .. } = a {
                committed_ids.push(id);
            }
        }
    }
    assert_eq!(committed_ids.len(), 8);
    assert_eq!(committed_payloads.len(), 8);
    for (idx, payload) in committed_payloads.iter().enumerate() {
        assert_eq!(payload.as_ref(), format!("post-rec-{idx}").as_bytes());
    }
}
