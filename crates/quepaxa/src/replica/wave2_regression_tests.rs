//! Wave 2 regression and property tests for RC-2 (Durable v4 identity, local sticky
//! `was_member`, checked `u32` recorder bounds, and `MAX_SLOT` snapshot prefix parity).

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;
use core::time::Duration;
use proptest::prelude::*;

use super::Replica;
use crate::api::{Action, Config, Error, Input};
use crate::core_state::CoreState;
use crate::dedup::Dedup;
use crate::durable::Record;
use crate::frame::Frame;
use crate::schedule::Schedule;
use crate::types::{MAX_SLOT, NodeId, Slot, Timestamp};

const MAX_VALID_BATCH: u32 = (u32::MAX - 111) / 3;

fn base_cfg(id: u32, members: &[u32]) -> Config {
    Config::new([0x22; 16], NodeId(id), members.iter().copied().map(NodeId).collect(), [id as u8 + 1; 32])
}

fn step_cluster(
    nodes: &mut BTreeMap<NodeId, Replica>,
    disks: &mut BTreeMap<NodeId, Vec<Bytes>>,
    now: &mut u64,
    rounds: usize,
) -> Vec<(NodeId, Action)> {
    let mut observed = Vec::new();
    let mut queue = alloc::collections::VecDeque::new();
    let drain_node = |id: NodeId,
                      r: &mut Replica,
                      disks: &mut BTreeMap<NodeId, Vec<Bytes>>,
                      now: &mut u64,
                      queue: &mut alloc::collections::VecDeque<crate::api::Outbound>,
                      observed: &mut Vec<(NodeId, Action)>| {
        let mut actions = Vec::new();
        loop {
            actions.clear();
            r.poll_actions(&mut actions);
            if actions.is_empty() {
                break;
            }
            for a in actions.drain(..) {
                match a {
                    Action::Persist { id: pid, records, then, mode } => {
                        let d = disks.entry(id).or_default();
                        if mode.is_replace() {
                            d.clear();
                        }
                        d.extend(records.into_iter().map(Frame::into_bytes));
                        queue.extend(then);
                        *now += 1;
                        r.handle(Timestamp(*now), Input::Persisted(pid)).unwrap();
                    }
                    Action::Send(out) => queue.push_back(out),
                    other => observed.push((id, other)),
                }
            }
        }
    };

    for _ in 0..rounds {
        let ids: Vec<NodeId> = nodes.keys().copied().collect();
        for id in ids {
            let r = nodes.get_mut(&id).unwrap();
            drain_node(id, r, disks, now, &mut queue, &mut observed);
        }
        if queue.is_empty() {
            break;
        }
        while let Some(out) = queue.pop_front() {
            if let Some(target) = nodes.get_mut(&out.to) {
                *now += 1;
                target.handle(Timestamp(*now), Input::Message(out.frame.into_bytes())).unwrap();
                drain_node(out.to, target, disks, now, &mut queue, &mut observed);
            }
        }
    }
    observed
}

fn bootstrap_disk(cfg: &Config) -> (Replica, Vec<Bytes>) {
    let mut r = Replica::bootstrap(cfg.clone(), Timestamp(0)).unwrap();
    let mut actions = Vec::new();
    r.poll_actions(&mut actions);
    let mut disk = Vec::new();
    for a in actions {
        if let Action::Persist { id, records, .. } = a {
            disk.extend(records.into_iter().map(Frame::into_bytes));
            r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
        }
    }
    r.poll_actions(&mut Vec::new());
    (r, disk)
}

#[test]
fn p1_restart_rejects_every_immutable_config_change_before_and_after_compaction() {
    let cfg = base_cfg(0, &[0, 1, 2]);
    let (_, uncompacted) = bootstrap_disk(&cfg);

    // Compact a single-node replica to test post-compaction checkpoints too.
    let single_cfg = base_cfg(0, &[0]);
    let (mut single, mut compacted) = bootstrap_disk(&single_cfg);
    single.propose(Timestamp(2), Bytes::from_static(b"v0")).unwrap();
    let mut now = 2u64;
    let mut nodes = BTreeMap::from([(NodeId(0), single)]);
    let mut disks = BTreeMap::from([(NodeId(0), compacted)]);
    step_cluster(&mut nodes, &mut disks, &mut now, 32);
    let single = nodes.get_mut(&NodeId(0)).unwrap();
    let cs = single.core_state();
    single.compact(Timestamp(now + 1), Slot(0), cs).unwrap();
    step_cluster(&mut nodes, &mut disks, &mut now, 16);
    compacted = disks.remove(&NodeId(0)).unwrap();

    for (label, base, disk) in [("uncompacted", &cfg, &uncompacted), ("compacted", &single_cfg, &compacted)] {
        // Wrong node id
        let mut bad_id = base.clone();
        bad_id.id = NodeId(99);
        assert!(
            matches!(Replica::new(bad_id, disk.clone(), Timestamp(10)), Err(Error::InvalidConfig(_))),
            "{label}: wrong replica id must fail with InvalidConfig"
        );

        // Wrong cluster_id
        let mut bad_cluster = base.clone();
        bad_cluster.cluster_id = [0x99; 16];
        assert!(
            matches!(Replica::new(bad_cluster, disk.clone(), Timestamp(10)), Err(Error::InvalidConfig(_))),
            "{label}: wrong cluster_id must fail with InvalidConfig"
        );

        // Wrong members
        let mut bad_members = base.clone();
        bad_members.members.push(NodeId(42));
        assert!(
            matches!(Replica::new(bad_members, disk.clone(), Timestamp(10)), Err(Error::InvalidConfig(_))),
            "{label}: wrong members must fail with InvalidConfig"
        );

        // Wrong max_batch_bytes
        let mut bad_batch = base.clone();
        bad_batch.max_batch_bytes *= 2;
        assert!(
            matches!(Replica::new(bad_batch, disk.clone(), Timestamp(10)), Err(Error::InvalidConfig(_))),
            "{label}: wrong max_batch_bytes must fail with InvalidConfig"
        );

        // Wrong max_message_bytes
        let mut bad_msg = base.clone();
        bad_msg.max_message_bytes *= 2;
        assert!(
            matches!(Replica::new(bad_msg, disk.clone(), Timestamp(10)), Err(Error::InvalidConfig(_))),
            "{label}: wrong max_message_bytes must fail with InvalidConfig"
        );
    }

    // Wrong leader_order before compaction must ALSO fail with InvalidConfig.
    let mut bad_order = cfg.clone();
    bad_order.leader_order = alloc::vec![NodeId(2), NodeId(0), NodeId(1)];
    assert!(
        matches!(Replica::new(bad_order, uncompacted.clone(), Timestamp(10)), Err(Error::InvalidConfig(_))),
        "uncompacted: wrong leader_order must fail with InvalidConfig"
    );

    // Non-empty durable log without Genesis fails closed.
    let no_genesis = [Record::Incarnation(1).encode().into_bytes()];
    assert_eq!(
        Replica::new(cfg.clone(), no_genesis, Timestamp(10)).err(),
        Some(Error::CorruptRecord { index: 0 }),
        "non-empty durable log missing Genesis must fail closed"
    );

    // Mid-bootstrap crash after Genesis alone (before Incarnation(1) hits disk) recovers cleanly.
    let genesis_only = [uncompacted[0].clone()];
    let recovered = Replica::new(cfg.clone(), genesis_only, Timestamp(10)).unwrap();
    assert_eq!(recovered.incarnation(), 1);
    let mut bad_after_torn = cfg;
    bad_after_torn.id = NodeId(55);
    assert!(matches!(
        Replica::new(bad_after_torn, [uncompacted[0].clone()], Timestamp(10)),
        Err(Error::InvalidConfig(_))
    ));
}

#[test]
fn p2_compaction_and_restart_preserve_was_member_for_joined_then_removed_replica() {
    let initial = [0u32, 1, 2];
    let mut nodes = BTreeMap::new();
    let mut disks = BTreeMap::new();
    for id in [0u32, 1, 2, 3] {
        let mut cfg = base_cfg(id, &initial);
        if id == 3 {
            cfg.follow_interval = Some(Duration::from_millis(50));
        }
        let r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        nodes.insert(NodeId(id), r);
        disks.insert(NodeId(id), Vec::new());
    }
    let mut now = 1u64;
    step_cluster(&mut nodes, &mut disks, &mut now, 32);

    // Epoch 1: join NodeId(3).
    nodes
        .get_mut(&NodeId(0))
        .unwrap()
        .propose_reconfiguration(
            Timestamp(now + 1),
            alloc::vec![NodeId(0), NodeId(1), NodeId(2), NodeId(3)],
            Vec::new(),
        )
        .unwrap();
    step_cluster(&mut nodes, &mut disks, &mut now, 64);
    for i in 0..70u32 {
        now += 1;
        nodes
            .get_mut(&NodeId(0))
            .unwrap()
            .propose(Timestamp(now), Bytes::from(alloc::format!("join-{i}")))
            .unwrap();
        step_cluster(&mut nodes, &mut disks, &mut now, 16);
    }
    now += 60_000_000;
    nodes.get_mut(&NodeId(3)).unwrap().handle_timeout(Timestamp(now)).unwrap();
    step_cluster(&mut nodes, &mut disks, &mut now, 32);
    assert!(nodes[&NodeId(3)].log_state.was_member(), "node 3 joined and must be marked was_member");

    // Epoch 2: remove NodeId(3) and advance past LAG so epoch 1 drops from Schedule::history.
    nodes
        .get_mut(&NodeId(0))
        .unwrap()
        .propose_reconfiguration(Timestamp(now + 1), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], Vec::new())
        .unwrap();
    step_cluster(&mut nodes, &mut disks, &mut now, 64);
    for i in 0..80u32 {
        now += 1;
        nodes
            .get_mut(&NodeId(0))
            .unwrap()
            .propose(Timestamp(now), Bytes::from(alloc::format!("rm-{i}")))
            .unwrap();
        step_cluster(&mut nodes, &mut disks, &mut now, 16);
    }

    // Node 3 catches up, compacts through its emitted prefix, and restarts.
    for _ in 0..8 {
        now += 60_000_000;
        nodes.get_mut(&NodeId(3)).unwrap().handle_timeout(Timestamp(now)).unwrap();
        step_cluster(&mut nodes, &mut disks, &mut now, 32);
    }
    let emitted = nodes[&NodeId(3)].emitted_index();
    assert!(emitted > 140, "node 3 should have emitted past epoch 2 removal (got {emitted})");
    let cs3 = nodes[&NodeId(3)].core_state();
    nodes.get_mut(&NodeId(3)).unwrap().compact(Timestamp(now + 1), Slot(emitted - 1), cs3).unwrap();
    step_cluster(&mut nodes, &mut disks, &mut now, 16);

    // Restart node 3 from its compacted disk: schedule no longer mentions node 3 and registers are empty.
    let mut cfg3 = base_cfg(3, &initial);
    cfg3.follow_interval = Some(Duration::from_millis(50));
    cfg3.seed = [0x33; 32];
    let restarted = Replica::new(cfg3, disks[&NodeId(3)].clone(), Timestamp(now + 2)).unwrap();
    assert!(
        restarted.log_state.was_member(),
        "was_member must survive compaction and restart even after joining and being removed"
    );

    // Re-insert restarted node 3 and verify it actually emits Action::Retired.
    nodes.insert(NodeId(3), restarted);
    let mut retired = false;
    for _ in 0..20 {
        let evs = step_cluster(&mut nodes, &mut disks, &mut now, 32);
        if evs.iter().any(|(id, a)| *id == NodeId(3) && matches!(a, Action::Retired { epoch: 2 })) {
            retired = true;
            break;
        }
        now += 60_000_000;
        for r in nodes.values_mut() {
            r.handle_timeout(Timestamp(now)).unwrap();
        }
    }
    assert!(retired, "restarted removed member must still reach Action::Retired");
}

#[test]
fn p2_config_rejects_max_batch_bytes_that_overflows_3_value_recorder_u32() {
    let mut over = base_cfg(0, &[0]);
    over.max_batch_bytes = MAX_VALID_BATCH + 1;
    over.max_message_bytes = u32::MAX;
    assert!(
        matches!(Replica::bootstrap(over, Timestamp(0)), Err(Error::InvalidConfig(_))),
        "max_batch_bytes above 3-value recorder u32 bound must be rejected"
    );

    let mut exact = base_cfg(0, &[0]);
    exact.max_batch_bytes = MAX_VALID_BATCH;
    exact.max_message_bytes = u32::MAX;
    assert!(exact.validate().is_ok(), "exact MAX_VALID_BATCH with max_message_bytes=u32::MAX must validate");
}

#[test]
fn p3_max_slot_snapshot_prefix_round_trips_through_compact_install_and_recover() {
    let members = alloc::vec![NodeId(0), NodeId(1), NodeId(2)];
    let cfg = base_cfg(0, &[0, 1, 2]);
    let cs_at_max = CoreState {
        cluster_id: cfg.cluster_id,
        next: MAX_SLOT + 1,
        leaders: members.clone(),
        schedule: Schedule::with_order(members.clone()),
        dedup: Dedup::default(),
    }
    .encode();

    // Installing a snapshot covering 0..=MAX_SLOT must succeed.
    let (mut r, _) = bootstrap_disk(&cfg);
    assert_eq!(r.install_snapshot(Timestamp(2), Slot(MAX_SLOT), cs_at_max.clone()), Ok(true));
    assert_eq!(r.emitted_index(), MAX_SLOT + 1);

    // Compacting a replica that emitted MAX_SLOT using its own core_state() must succeed.
    let (mut r2, _) = bootstrap_disk(&cfg);
    let cs_before_max = CoreState {
        cluster_id: cfg.cluster_id,
        next: MAX_SLOT,
        leaders: members.clone(),
        schedule: Schedule::with_order(members.clone()),
        dedup: Dedup::default(),
    }
    .encode();
    assert_eq!(r2.install_snapshot(Timestamp(2), Slot(MAX_SLOT - 1), cs_before_max), Ok(true));
    let mut a = Vec::new();
    r2.poll_actions(&mut a);
    for act in a.drain(..) {
        if let Action::Persist { id, .. } = act {
            r2.handle(Timestamp(3), Input::Persisted(id)).unwrap();
        }
    }
    r2.poll_actions(&mut a);
    // Single-node replica at MAX_SLOT decides and emits MAX_SLOT, then compacts through MAX_SLOT.
    let single_cfg = base_cfg(0, &[0]);
    let old_cs = CoreState {
        cluster_id: [0x11; 16],
        next: MAX_SLOT,
        leaders: alloc::vec![NodeId(0)],
        schedule: Schedule::with_order(alloc::vec![NodeId(0)]),
        dedup: Dedup::default(),
    }
    .encode();
    let mut single =
        Replica::recover_new_cluster(single_cfg.clone(), Slot(MAX_SLOT - 1), old_cs, Timestamp(0)).unwrap();
    let mut now = 1u64;
    let mut nodes = BTreeMap::from([(NodeId(0), single)]);
    let mut disks = BTreeMap::from([(NodeId(0), Vec::new())]);
    step_cluster(&mut nodes, &mut disks, &mut now, 16);
    nodes.get_mut(&NodeId(0)).unwrap().propose(Timestamp(now + 1), Bytes::from_static(b"last-slot")).unwrap();
    step_cluster(&mut nodes, &mut disks, &mut now, 32);
    single = nodes.remove(&NodeId(0)).unwrap();
    assert_eq!(single.emitted_index(), MAX_SLOT + 1);
    let own_cs = single.core_state();
    assert_eq!(single.compact(Timestamp(now + 2), Slot(MAX_SLOT), own_cs.clone()), Ok(()));

    // recover_new_cluster at Slot(MAX_SLOT) must also succeed; Slot(MAX_SLOT + 1) must fail.
    let mut new_cfg = single_cfg;
    new_cfg.cluster_id = [0x33; 16];
    assert!(Replica::recover_new_cluster(new_cfg.clone(), Slot(MAX_SLOT), own_cs, Timestamp(0)).is_ok());
    let past_max = CoreState {
        cluster_id: [0x22; 16],
        next: MAX_SLOT + 2,
        leaders: alloc::vec![NodeId(0)],
        schedule: Schedule::with_order(alloc::vec![NodeId(0)]),
        dedup: Dedup::default(),
    }
    .encode();
    assert_eq!(
        Replica::recover_new_cluster(new_cfg, Slot(MAX_SLOT + 1), past_max, Timestamp(0)).unwrap_err(),
        Error::InvalidCoreState
    );
}

proptest! {
    #[test]
    fn prop_genesis_mutation_rejected_and_tunables_accepted_on_restart(
        field in 0u8..6,
        tunable_retransmit_ms in 10u64..500,
        tunable_inline in 64u32..4096,
        tunable_window in 1u32..=16,
    ) {
        let base = base_cfg(0, &[0, 1, 2]);
        let (_, disk) = bootstrap_disk(&base);

        // Mutating any tunable field must still restart cleanly.
        let mut ok_cfg = base.clone();
        ok_cfg.seed = [0xFE; 32];
        ok_cfg.retransmit_interval = Duration::from_millis(tunable_retransmit_ms);
        ok_cfg.inline_batch_bytes = tunable_inline;
        ok_cfg.max_in_flight_slots = tunable_window;
        prop_assert!(Replica::new(ok_cfg, disk.clone(), Timestamp(5)).is_ok());

        // Mutating any immutable genesis field must fail with Error::InvalidConfig.
        let mut bad = base.clone();
        bad.seed = [0xFD; 32];
        match field {
            0 => bad.id = NodeId(7),
            1 => bad.cluster_id[0] ^= 0xFF,
            2 => bad.members.push(NodeId(9)),
            3 => bad.leader_order = alloc::vec![NodeId(1), NodeId(2), NodeId(0)],
            4 => bad.max_batch_bytes *= 2,
            _ => bad.max_message_bytes *= 2,
        }
        prop_assert!(matches!(Replica::new(bad, disk, Timestamp(5)), Err(Error::InvalidConfig(_))));
    }

    #[test]
    fn prop_max_batch_bytes_validates_iff_3_value_recorder_fits_u32(
        delta in -256i64..=256i64,
    ) {
        let candidate = (i64::from(MAX_VALID_BATCH) + delta) as u32;
        let mut cfg = base_cfg(0, &[0]);
        cfg.max_batch_bytes = candidate;
        cfg.max_message_bytes = u32::MAX;
        let fits = 12u64 + 3u64 * (33u64 + u64::from(candidate)) <= u64::from(u32::MAX);
        prop_assert_eq!(cfg.validate().is_ok(), fits);
    }
}
