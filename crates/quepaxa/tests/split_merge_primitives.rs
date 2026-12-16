//! Black-box acceptance tests for Split (Pattern A & B), Merge drain/retire, and
//! `install_snapshot` barrier/proposal resolution primitives.

mod common;

use std::collections::BTreeMap;

use bytes::Bytes;
use common::{T0, drain};
use quepaxa::{
    Action, Config, DropReason, Error, Frame, Input, NodeId, ProposalId, Replica, Slot, Timestamp,
};

const T1: Timestamp = Timestamp(1_000_000);

fn mk_cfg(cluster_id: [u8; 16], id: u32, members: &[u32]) -> Config {
    Config::new(cluster_id, NodeId(id), members.iter().copied().map(NodeId).collect(), [id as u8 + 21; 32])
}

fn drive_cluster(rs: &mut [Replica], disks: &mut [Vec<Bytes>], now: Timestamp) -> Vec<(usize, Action)> {
    let idx_of: BTreeMap<NodeId, usize> = rs.iter().enumerate().map(|(i, r)| (r.id(), i)).collect();
    let mut queue = std::collections::VecDeque::<(usize, Input)>::new();
    let mut seen = Vec::new();
    let mut steps = 0usize;

    loop {
        for (i, r) in rs.iter_mut().enumerate() {
            for a in drain(r) {
                match a {
                    Action::Persist { id, records, then, mode } => {
                        if mode.is_replace() {
                            disks[i].clear();
                        }
                        disks[i].extend(records.into_iter().map(Frame::into_bytes));
                        for o in then {
                            if let Some(&dst) = idx_of.get(&o.to) {
                                queue.push_back((dst, Input::Message(o.frame.into_bytes())));
                            }
                        }
                        queue.push_back((i, Input::Persisted(id)));
                    }
                    Action::Send(o) => {
                        if let Some(&dst) = idx_of.get(&o.to) {
                            queue.push_back((dst, Input::Message(o.frame.into_bytes())));
                        }
                    }
                    other => seen.push((i, other)),
                }
            }
        }
        let Some((dst, input)) = queue.pop_front() else {
            return seen;
        };
        steps += 1;
        assert!(steps < 100_000, "cluster failed to settle");
        rs[dst].handle(now, input).unwrap();
    }
}

fn settle_one(r: &mut Replica, disk: &mut Vec<Bytes>, now: Timestamp) -> Vec<Action> {
    let mut seen = Vec::new();
    let mut pending = drain(r);
    while !pending.is_empty() {
        let mut acks = Vec::new();
        for a in pending.drain(..) {
            match a {
                Action::Persist { id, records, mode, .. } => {
                    if mode.is_replace() {
                        disk.clear();
                    }
                    disk.extend(records.into_iter().map(Frame::into_bytes));
                    acks.push(id);
                }
                other => seen.push(other),
            }
        }
        for id in acks {
            r.handle(now, Input::Persisted(id)).unwrap();
            pending.extend(drain(r));
        }
    }
    seen
}

#[test]
fn split_pattern_a_starts_fresh_child_at_slot_zero_despite_parent_emit_skew() {
    let parent_cid = *b"split-a-parent-1";
    let child_cid = *b"split-a-child--2";
    let members = [0u32, 1, 2];

    let mut parent: Vec<Replica> =
        members.iter().map(|&id| Replica::bootstrap(mk_cfg(parent_cid, id, &members), T0).unwrap()).collect();
    let mut p_disks = vec![Vec::new(); 3];
    drive_cluster(&mut parent, &mut p_disks, T0);

    // Commit initial data + deterministic split barrier + a post-split parent write.
    parent[0].propose(T1, Bytes::from_static(b"PUT a 1")).unwrap();
    drive_cluster(&mut parent, &mut p_disks, T1);
    parent[0].propose(T1, Bytes::from_static(b"SPLIT_BARRIER")).unwrap();
    let seen = drive_cluster(&mut parent, &mut p_disks, T1);

    let split_slot = seen
        .iter()
        .find_map(|(i, a)| match a {
            Action::Commit { slot, entries }
                if *i == 0 && entries.iter().any(|e| e.payload.as_ref() == b"SPLIT_BARRIER") =>
            {
                Some(*slot)
            }
            _ => None,
        })
        .expect("split barrier must commit");

    // Simulate post-split writes advancing parent[0] & parent[1] ahead while parent[2] is paused
    // right at `split_slot` (causing `emitted_index` skew across replicas).
    parent[0].propose(T1, Bytes::from_static(b"PUT a 2")).unwrap();
    let mut two_only = Vec::new();
    for (i, r) in parent.iter_mut().enumerate().take(2) {
        two_only.extend(drain(r).into_iter().map(|a| (i, a)));
    }
    let mut q = std::collections::VecDeque::<(usize, Input)>::new();
    while !two_only.is_empty() || !q.is_empty() {
        for (i, a) in two_only.drain(..) {
            match a {
                Action::Persist { id, records, then, mode } => {
                    if mode.is_replace() {
                        p_disks[i].clear();
                    }
                    p_disks[i].extend(records.into_iter().map(Frame::into_bytes));
                    for o in then {
                        if o.to.0 < 2 {
                            q.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes())));
                        }
                    }
                    q.push_back((i, Input::Persisted(id)));
                }
                Action::Send(o) if o.to.0 < 2 => {
                    q.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes())));
                }
                _ => {}
            }
        }
        if let Some((dst, input)) = q.pop_front() {
            parent[dst].handle(T1, input).unwrap();
            two_only.extend(drain(&mut parent[dst]).into_iter().map(|a| (dst, a)));
        }
    }
    assert!(parent[0].emitted_index() > split_slot.0 + 1);
    assert_eq!(parent[2].emitted_index(), split_slot.0 + 1);

    // Pattern A: every replica builds its child directly at Slot(0) from deterministic state at
    // `split_slot`, unaffected by parent `emitted_index` skew.
    let mut child: Vec<Replica> =
        members.iter().map(|&id| Replica::bootstrap(mk_cfg(child_cid, id, &members), T1).unwrap()).collect();
    let mut c_disks = vec![Vec::new(); 3];
    drive_cluster(&mut child, &mut c_disks, T1);
    for c in &child {
        assert_eq!(c.emitted_index(), 0);
        assert_eq!(c.commit_index(), 0);
        assert_eq!(c.metrics().epoch, 0);
        assert!(c.is_idle());
    }

    child[1].propose(T1, Bytes::from_static(b"PUT child_key 99")).unwrap();
    let child_seen = drive_cluster(&mut child, &mut c_disks, T1);
    assert!(child_seen.iter().any(|(i, a)| {
        *i == 0
            && matches!(
                a,
                Action::Commit { slot, entries }
                    if *slot == Slot(0) && entries.iter().any(|e| e.payload.as_ref() == b"PUT child_key 99")
            )
    }));
}

#[test]
fn split_pattern_b_requires_synchronized_through_and_preserves_dedup_floor() {
    let parent_cid = *b"split-b-parent-1";
    let child_cid = *b"split-b-child--2";
    let members = [0u32, 1, 2];

    let mut parent: Vec<Replica> =
        members.iter().map(|&id| Replica::bootstrap(mk_cfg(parent_cid, id, &members), T0).unwrap()).collect();
    let mut p_disks = vec![Vec::new(); 3];
    drive_cluster(&mut parent, &mut p_disks, T0);

    parent[0].propose(T1, Bytes::from_static(b"parent-w0")).unwrap();
    drive_cluster(&mut parent, &mut p_disks, T1);
    parent[1].propose(T1, Bytes::from_static(b"parent-w1")).unwrap();
    drive_cluster(&mut parent, &mut p_disks, T1);

    // Synchronize all parent replicas at identical `through == emitted_index() - 1`.
    let through = Slot(parent[0].emitted_index() - 1);
    assert!(parent.iter().all(|r| r.emitted_index() - 1 == through.0));
    let coord_cs = parent[0].core_state();

    // Mismatched `through` vs `core_state` is rejected with InvalidCoreState.
    assert_eq!(
        Replica::recover_new_cluster(
            mk_cfg(child_cid, 0, &members),
            Slot(through.0 + 1),
            coord_cs.clone(),
            T1
        )
        .err(),
        Some(Error::InvalidCoreState)
    );

    // Synchronized `(through, coord_cs)` initializes every child replica at `through + 1`.
    let mut child: Vec<Replica> = members
        .iter()
        .map(|&id| {
            Replica::recover_new_cluster(mk_cfg(child_cid, id, &members), through, coord_cs.clone(), T1)
                .unwrap()
        })
        .collect();
    let mut c_disks = vec![Vec::new(); 3];
    drive_cluster(&mut child, &mut c_disks, T1);

    for (i, c) in child.iter().enumerate() {
        assert_eq!(c.emitted_index(), through.0 + 1);
        assert_eq!(c.commit_index(), through.0 + 1);
        // Nodes 0 and 1 committed entries in parent (incarnation 1), so recovery advances them to 2;
        // node 2 never proposed in parent so it starts at 1.
        assert_eq!(c.incarnation(), if i < 2 { 2 } else { 1 });
        assert!(c.is_idle());
    }

    // New child proposals commit strictly at `Slot(through.0 + 1)` and reuse `ProposalId(0)` safely.
    let pid = child[0].propose(T1, Bytes::from_static(b"child-after-split")).unwrap();
    assert_eq!(pid, ProposalId(0));
    let child_seen = drive_cluster(&mut child, &mut c_disks, T1);
    assert!(child_seen.iter().any(|(i, a)| {
        *i == 0
            && matches!(
                a,
                Action::Commit { slot, entries }
                    if *slot == Slot(through.0 + 1)
                        && entries.iter().any(|e| e.payload.as_ref() == b"child-after-split")
            )
    }));
}

#[test]
fn merge_three_phase_drain_and_single_node_retirement() {
    let src_cid = *b"merge-source-001";
    let dst_cid = *b"merge-target-002";
    let members = [0u32, 1, 2];

    let mut src: Vec<Replica> =
        members.iter().map(|&id| Replica::bootstrap(mk_cfg(src_cid, id, &members), T0).unwrap()).collect();
    let mut src_disks = vec![Vec::new(); 3];
    let mut dst: Vec<Replica> =
        members.iter().map(|&id| Replica::bootstrap(mk_cfg(dst_cid, id, &members), T0).unwrap()).collect();
    let mut dst_disks = vec![Vec::new(); 3];

    drive_cluster(&mut src, &mut src_disks, T0);
    drive_cluster(&mut dst, &mut dst_disks, T0);

    // Empty `members` reconfiguration is always rejected; merge uses drain + read_barrier instead.
    assert!(matches!(
        src[0].propose_reconfiguration(T1, Vec::new(), Vec::new()),
        Err(Error::InvalidMembership(_))
    ));

    // Phase 1: source commits local & forwarded writes, then caller pauses new proposals and drains.
    src[0].propose(T1, Bytes::from_static(b"k1=v1")).unwrap();
    let mut src_kv = BTreeMap::new();
    for (i, a) in drive_cluster(&mut src, &mut src_disks, T1) {
        if i == 0
            && let Action::Commit { entries, .. } = a
        {
            for e in entries {
                src_kv.insert(e.payload, ());
            }
        }
    }
    src[2].propose(T1, Bytes::from_static(b"k2=v2")).unwrap();
    for (i, a) in drive_cluster(&mut src, &mut src_disks, T1) {
        if i == 0
            && let Action::Commit { entries, .. } = a
        {
            for e in entries {
                src_kv.insert(e.payload, ());
            }
        }
    }

    // Phase 2: read_barrier confirms all prior decided writes are visible at source before transfer.
    let barrier = src[0].read_barrier(T1).unwrap();
    let bar_seen = drive_cluster(&mut src, &mut src_disks, T1);
    let ready_slot = bar_seen
        .iter()
        .find_map(|(i, a)| match a {
            Action::ReadReady { id, slot } if *i == 0 && *id == barrier => Some(*slot),
            _ => None,
        })
        .expect("merge drain read_barrier must emit ReadReady");
    assert_eq!(src[0].emitted_index(), ready_slot.0 + 1);
    assert!(src.iter().all(|r| r.is_idle() && r.next_deadline().is_none()));

    // Phase 3: commit drained state into target group, then source may be retired/dropped locally.
    let mut dst_applied = Vec::new();
    for key in src_kv.keys() {
        dst[0].propose(T1, key.clone()).unwrap();
        for (i, a) in drive_cluster(&mut dst, &mut dst_disks, T1) {
            if i == 0
                && let Action::Commit { entries, .. } = a
            {
                dst_applied.extend(entries.into_iter().map(|e| e.payload));
            }
        }
    }
    assert_eq!(dst_applied, vec![Bytes::from_static(b"k1=v1"), Bytes::from_static(b"k2=v2")]);
    drop(src);

    // Contrast: single-node removal from a still-live 4-node group waits for Action::Retired.
    let live = [0u32, 1, 2, 3];
    let mut live_rs: Vec<Replica> = live
        .iter()
        .map(|&id| Replica::bootstrap(mk_cfg(*b"single-retire-03", id, &live), T0).unwrap())
        .collect();
    let mut live_disks = vec![Vec::new(); 4];
    drive_cluster(&mut live_rs, &mut live_disks, T0);
    live_rs[0].propose_reconfiguration(T1, vec![NodeId(1), NodeId(2), NodeId(3)], vec![]).unwrap();
    drive_cluster(&mut live_rs, &mut live_disks, T1);
    for k in 0..70u32 {
        if live_rs[1].metrics().epoch >= 1 {
            break;
        }
        live_rs[1].propose(T1, Bytes::from(format!("win-{k}"))).unwrap();
        drive_cluster(&mut live_rs, &mut live_disks, T1);
    }
    for r in &mut live_rs {
        r.handle_timeout(Timestamp(1_000_000_000)).unwrap();
    }
    let retired = drive_cluster(&mut live_rs, &mut live_disks, Timestamp(1_000_000_000));
    assert!(retired.iter().any(|(i, a)| *i == 0 && matches!(a, Action::Retired { epoch: 1 })));
}

#[test]
fn install_snapshot_resolves_covered_app_reconfigure_and_read_barrier() {
    let cid = *b"snap-barrier-001";
    let members = [0u32, 1, 2];
    let mut rs: Vec<Replica> =
        members.iter().map(|&id| Replica::bootstrap(mk_cfg(cid, id, &members), T0).unwrap()).collect();
    let mut disks = vec![Vec::new(); 3];
    drive_cluster(&mut rs, &mut disks, T0);

    // Replica 2 proposes an App entry and a Reconfigure entry; deliver its outbound messages to
    // replicas 0 and 1, while dropping all messages inbound to replica 2 so 2 lags behind.
    let mut q = std::collections::VecDeque::<(usize, Input)>::new();
    let enqueue_from = |idx: usize,
                        actions: Vec<Action>,
                        disk: &mut Vec<Bytes>,
                        q: &mut std::collections::VecDeque<(usize, Input)>| {
        for a in actions {
            match a {
                Action::Persist { id, records, then, mode } => {
                    if mode.is_replace() {
                        disk.clear();
                    }
                    disk.extend(records.into_iter().map(Frame::into_bytes));
                    for o in then {
                        if o.to.0 < 2 {
                            q.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes())));
                        }
                    }
                    q.push_back((idx, Input::Persisted(id)));
                }
                Action::Send(o) if o.to.0 < 2 => {
                    q.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes())));
                }
                _ => {}
            }
        }
    };
    let app_id = rs[2].propose(T1, Bytes::from_static(b"covered-app")).unwrap();
    enqueue_from(2, drain(&mut rs[2]), &mut disks[2], &mut q);
    let reconf_id = rs[2]
        .propose_reconfiguration(
            T1,
            vec![NodeId(0), NodeId(1), NodeId(2)],
            vec![NodeId(2), NodeId(0), NodeId(1)],
        )
        .unwrap();
    enqueue_from(2, drain(&mut rs[2]), &mut disks[2], &mut q);
    while let Some((dst, input)) = q.pop_front() {
        rs[dst].handle(T1, input).unwrap();
        let acts = drain(&mut rs[dst]);
        enqueue_from(dst, acts, &mut disks[dst], &mut q);
    }

    // Replicas 0 and 1 decided and emitted the slots; replica 2 still has emitted_index() == 0.
    assert!(rs[0].emitted_index() >= 1);
    assert_eq!(rs[2].emitted_index(), 0);

    // Compact replica 0 at `through` covering both decided entries.
    let through = Slot(rs[0].emitted_index() - 1);
    let cs = rs[0].core_state();
    rs[0].compact(T1, through, cs.clone()).unwrap();
    settle_one(&mut rs[0], &mut disks[0], T1);

    // Replica 2 issues a read_barrier while lagging; peers answer ReadReply + Compacted, so
    // replica 2 emits SnapshotNeeded and holds the read barrier until install_snapshot runs.
    let read_id = rs[2].read_barrier(T1).unwrap();
    let pre_snap = drive_cluster(&mut rs, &mut disks, T1);
    assert!(
        pre_snap.iter().any(|(i, a)| *i == 2 && matches!(a, Action::SnapshotNeeded { .. })),
        "lagging replica must emit SnapshotNeeded before snapshot install: {pre_snap:?}"
    );
    assert!(
        !pre_snap.iter().any(|(i, a)| *i == 2 && matches!(a, Action::ReadReady { id, .. } if *id == read_id)),
        "read_barrier must wait until snapshot covers the barrier slot"
    );

    assert!(rs[2].install_snapshot(T1, through, cs).unwrap());
    let mut resolved = settle_one(&mut rs[2], &mut disks[2], T1);
    resolved
        .extend(drive_cluster(&mut rs, &mut disks, T1).into_iter().filter(|(i, _)| *i == 2).map(|(_, a)| a));

    assert!(
        resolved
            .iter()
            .any(|a| matches!(a, Action::Committed { id, slot } if *id == app_id && *slot == through)),
        "covered App proposal must resolve as Committed at snapshot through: {resolved:?}"
    );
    assert!(
        resolved
            .iter()
            .any(|a| matches!(a, Action::Dropped { id, reason: DropReason::Unresolved } if *id == reconf_id)),
        "covered Reconfigure proposal must resolve as Dropped::Unresolved: {resolved:?}"
    );
    assert!(
        resolved.iter().any(|a| matches!(a, Action::ReadReady { id, .. } if *id == read_id)),
        "pending read_barrier must resolve after install_snapshot: {resolved:?}"
    );
    assert_eq!(rs[2].emitted_index(), through.0 + 1);
    // The decided reconfiguration takes effect at `s + 64`; drive through the window so every
    // replica advances to epoch 1 and becomes completely idle.
    assert!(!rs[0].is_idle(), "pending reconfiguration window must keep is_idle() == false");
    for k in 0..70u32 {
        if rs.iter().all(|r| r.metrics().epoch >= 1) {
            break;
        }
        rs[0].propose(T1, Bytes::from(format!("post-snap-{k}"))).unwrap();
        drive_cluster(&mut rs, &mut disks, T1);
    }
    assert!(rs.iter().all(|r| r.metrics().epoch == 1));
    // Drain any short-lived liveness/ack timers (`watch` ack flush) like a real host loop.
    let mut ticks = 0usize;
    while let Some(d) = rs.iter().filter_map(|r| r.next_deadline()).min() {
        ticks += 1;
        assert!(ticks < 16, "timers failed to converge to idle: {d:?}");
        for r in &mut rs {
            r.handle_timeout(d).unwrap();
        }
        drive_cluster(&mut rs, &mut disks, d);
    }
    for r in &rs {
        assert!(
            r.is_idle() && r.next_deadline().is_none(),
            "replica {:?} not idle: is_idle={}, deadline={:?}, epoch={}, emitted={}, committed={}",
            r.id(),
            r.is_idle(),
            r.next_deadline(),
            r.metrics().epoch,
            r.emitted_index(),
            r.commit_index()
        );
    }
}
