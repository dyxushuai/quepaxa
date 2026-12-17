use alloc::vec::Vec;
use bytes::Bytes;
use core::time::Duration;

use super::*;
use crate::api::{Action, Config, ConfigError, Error, Input, PersistMode, PlacementConfig};
use crate::core_state::CoreState;
use crate::dedup::Dedup;
use crate::durable::Record;
use crate::frame::Frame;
use crate::schedule::Schedule;
use crate::types::{MAX_SLOT, NodeId, PersistId, ProposalId, Slot, Timestamp};

fn make_old_core_state(cluster_id: [u8; 16], next: u64, leaders: Vec<NodeId>, dedup: Dedup) -> Bytes {
    let mut schedule = Schedule::with_order(leaders.clone());
    for s in 0..next.min(12) {
        schedule.observe(Slot(s), *leaders.last().unwrap_or(&NodeId(0)), crate::schedule::BatchKind::Normal);
    }
    CoreState { cluster_id, next, leaders, schedule, dedup }.encode()
}

#[test]
fn recover_new_cluster_resets_schedule_preserves_dedup_and_persists_replace() {
    let old_cluster = [1u8; 16];
    let new_cluster = [2u8; 16];
    let mut dedup = Dedup::default();
    dedup.first_time(NodeId(9), 4, ProposalId(77));
    let old_cs = make_old_core_state(old_cluster, 5, alloc::vec![NodeId(0), NodeId(1), NodeId(2)], dedup);

    let mut cfg = Config::new(new_cluster, NodeId(5), alloc::vec![NodeId(5), NodeId(6)], [9; 32]);
    cfg.leader_order = alloc::vec![NodeId(6), NodeId(5)];
    cfg.placement = Some(PlacementConfig::default());
    let expected_wire_id = cfg.wire_cluster_id();

    let mut r = Replica::recover_new_cluster(cfg.clone(), Slot(4), old_cs, Timestamp(100)).unwrap();
    assert_eq!(r.incarnation(), 1);
    assert_eq!(r.emitted_index(), 5);
    assert_eq!(r.commit_index(), 5);
    assert_eq!(r.wire_cluster_id(), expected_wire_id);
    assert_eq!(r.next_alloc, 5);
    assert!(!r.phase.fenced());
    assert_eq!(r.log_state.schedule().epoch(), (0, 0));
    assert_eq!(r.log_state.schedule().generation(), 0);
    assert_eq!(r.log_state.schedule().leader(Slot(5)), NodeId(6));
    assert!(r.log_state.was_member());
    assert!(r.log_state.dedup().contains(NodeId(9), 4, ProposalId(77)));

    let mut actions = Vec::new();
    r.poll_actions(&mut actions);
    assert_eq!(actions.len(), 1);
    let persisted = match actions.pop().unwrap() {
        Action::Persist { id: PersistId(0), records, then, mode } if mode.is_replace() => {
            assert!(then.is_empty());
            assert_eq!(records.len(), 3);
            assert_eq!(Record::decode(&records[0].to_bytes()).unwrap(), Record::Genesis(genesis_meta(&cfg)));
            assert_eq!(Record::decode(&records[1].to_bytes()).unwrap(), Record::Incarnation(1));
            assert!(matches!(
                Record::decode(&records[2].to_bytes()).unwrap(),
                Record::Compacted { through: Slot(4), was_member: true, .. }
            ));
            records.into_iter().map(Frame::into_bytes).collect::<Vec<_>>()
        }
        other => panic!("unexpected action: {other:?}"),
    };

    // Restarting from the persisted checkpoint preserves slot 5 floor and new cluster config.
    let mut r2 = Replica::new(cfg, persisted, Timestamp(200)).unwrap();
    assert_eq!(r2.incarnation(), 2);
    assert_eq!(r2.emitted_index(), 5);
    assert_eq!(r2.commit_index(), 5);
    let mut a2 = Vec::new();
    r2.poll_actions(&mut a2);
    assert!(matches!(a2[..], [Action::Persist { id: PersistId(0), mode: PersistMode::Append, .. }]));
}

#[test]
fn recover_new_cluster_rejects_invalid_inputs() {
    let old_cluster = [1u8; 16];
    let new_cluster = [2u8; 16];
    let old_cs = make_old_core_state(old_cluster, 5, alloc::vec![NodeId(0), NodeId(1)], Dedup::default());

    let mut bad_cfg = Config::new(new_cluster, NodeId(0), Vec::new(), [1; 32]);
    assert!(matches!(
        Replica::recover_new_cluster(bad_cfg.clone(), Slot(4), old_cs.clone(), Timestamp(0)),
        Err(Error::InvalidMembership(_))
    ));
    bad_cfg.members = alloc::vec![NodeId(0)];

    let same_cluster_cfg = Config::new(old_cluster, NodeId(0), alloc::vec![NodeId(0)], [1; 32]);
    assert_eq!(
        Replica::recover_new_cluster(same_cluster_cfg, Slot(4), old_cs.clone(), Timestamp(0)).unwrap_err(),
        Error::InvalidConfig(ConfigError::ClusterIdMismatch)
    );

    let good_cfg = Config::new(new_cluster, NodeId(0), alloc::vec![NodeId(0)], [1; 32]);
    assert_eq!(
        Replica::recover_new_cluster(good_cfg.clone(), Slot(3), old_cs.clone(), Timestamp(0)).unwrap_err(),
        Error::InvalidCoreState
    );
    assert_eq!(
        Replica::recover_new_cluster(good_cfg.clone(), Slot(MAX_SLOT + 1), old_cs, Timestamp(0)).unwrap_err(),
        Error::InvalidCoreState
    );
    assert_eq!(
        Replica::recover_new_cluster(good_cfg.clone(), Slot(u64::MAX), Bytes::new(), Timestamp(0))
            .unwrap_err(),
        Error::InvalidCoreState
    );
    assert_eq!(
        Replica::recover_new_cluster(good_cfg, Slot(0), Bytes::from_static(b"bad"), Timestamp(0))
            .unwrap_err(),
        Error::InvalidCoreState
    );
}

#[test]
fn recover_new_cluster_single_node_commits_at_next_slot_and_observer_follows() {
    let old_cs = make_old_core_state([1u8; 16], 3, alloc::vec![NodeId(0), NodeId(1)], Dedup::default());
    let cfg = Config::new([3u8; 16], NodeId(7), alloc::vec![NodeId(7)], [5; 32]);
    let mut r = Replica::recover_new_cluster(cfg, Slot(2), old_cs, Timestamp(10)).unwrap();

    let mut actions = Vec::new();
    r.poll_actions(&mut actions);
    let Action::Persist { id, .. } = actions.pop().unwrap() else { panic!("expected Persist") };
    r.handle(Timestamp(11), Input::Persisted(id)).unwrap();
    r.propose(Timestamp(12), Bytes::from_static(b"after-recovery")).unwrap();

    let mut committed = Vec::new();
    for step in 0..10 {
        r.poll_actions(&mut actions);
        if actions.is_empty() {
            break;
        }
        for action in core::mem::take(&mut actions) {
            match action {
                Action::Persist { id, .. } => {
                    r.handle(Timestamp(13 + step), Input::Persisted(id)).unwrap();
                }
                Action::Commit { slot, entries } => committed.push((slot, entries.len())),
                _ => {}
            }
        }
    }
    assert_eq!(committed, alloc::vec![(Slot(3), 1)]);

    // Outside observer with follow_interval > 0 gates initial CatchUp behind Persist(0).
    let old_cs2 = make_old_core_state([1u8; 16], 3, alloc::vec![NodeId(0)], Dedup::default());
    let mut obs_cfg = Config::new([4u8; 16], NodeId(99), alloc::vec![NodeId(0), NodeId(1)], [6; 32]);
    obs_cfg.follow_interval = Some(Duration::from_nanos(100));
    let mut obs = Replica::recover_new_cluster(obs_cfg, Slot(2), old_cs2, Timestamp(10)).unwrap();
    assert!(!obs.log_state.was_member());
    let mut obs_actions = Vec::new();
    obs.poll_actions(&mut obs_actions);
    assert!(matches!(
        &obs_actions[..],
        [Action::Persist { id: PersistId(0), mode: PersistMode::Replace, then, .. }] if then.len() == 2
    ));
}

#[test]
fn recover_new_cluster_reused_node_id_advances_incarnation_past_old_dedup() {
    let mut dedup = Dedup::default();
    for inc in 1..=5 {
        dedup.first_time(NodeId(0), inc, ProposalId(0));
    }
    let old_cs = make_old_core_state([1u8; 16], 4, alloc::vec![NodeId(0), NodeId(1)], dedup);
    let multi_cfg = Config::new([5u8; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1)], [8; 32]);
    let mut multi = Replica::recover_new_cluster(multi_cfg, Slot(3), old_cs.clone(), Timestamp(10)).unwrap();
    assert_eq!(multi.incarnation(), 6);
    assert_eq!(multi.next_deadline(), None);
    let mut multi_actions = Vec::new();
    multi.poll_actions(&mut multi_actions);
    assert!(matches!(
        &multi_actions[..],
        [Action::Persist { id: PersistId(0), then, mode: PersistMode::Replace, .. }] if then.is_empty()
    ));
    multi_actions.clear();
    multi.handle_timeout(Timestamp(10)).unwrap();
    multi.poll_actions(&mut multi_actions);
    assert!(multi_actions.is_empty());
    assert_eq!(multi.next_deadline(), None);

    let cfg = Config::new([6u8; 16], NodeId(0), alloc::vec![NodeId(0)], [8; 32]);
    let mut r = Replica::recover_new_cluster(cfg, Slot(3), old_cs, Timestamp(10)).unwrap();
    assert_eq!(r.incarnation(), 6);
    assert_eq!(r.next_deadline(), None);

    let mut actions = Vec::new();
    r.poll_actions(&mut actions);
    let Action::Persist { id, records, then, mode: PersistMode::Replace } = actions.pop().unwrap() else {
        panic!("expected Persist");
    };
    assert!(then.is_empty());
    assert!(matches!(Record::decode(&records[0].to_bytes()).unwrap(), Record::Genesis(_)));
    assert_eq!(Record::decode(&records[1].to_bytes()).unwrap(), Record::Incarnation(6));
    r.handle_timeout(Timestamp(10)).unwrap();
    r.poll_actions(&mut actions);
    assert!(actions.is_empty());
    r.handle(Timestamp(11), Input::Persisted(id)).unwrap();
    let pid = r.propose(Timestamp(12), Bytes::from_static(b"fresh-on-reused-id")).unwrap();

    let mut committed = Vec::new();
    for step in 0..10 {
        r.poll_actions(&mut actions);
        if actions.is_empty() {
            break;
        }
        for action in core::mem::take(&mut actions) {
            match action {
                Action::Persist { id, .. } => {
                    r.handle(Timestamp(13 + step), Input::Persisted(id)).unwrap();
                }
                Action::Committed { id, slot } => committed.push((id, slot)),
                _ => {}
            }
        }
    }
    assert_eq!(committed, alloc::vec![(pid, Slot(4))]);
}

#[test]
fn from_parts_seeds_peer_incarnations_and_initial_in_flight_slots_metric() {
    let mut dedup = Dedup::default();
    dedup.first_time(NodeId(1), 5, ProposalId(0));
    let members = alloc::vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut cfg = Config::new([7u8; 16], NodeId(0), members.clone(), [3; 32]);
    cfg.max_in_flight_slots = 4;
    let validated = cfg.clone().into_validated().unwrap();
    let schedule = Schedule::with_order(members.clone());
    let cs = CoreState {
        cluster_id: cfg.cluster_id,
        next: 1,
        leaders: members,
        schedule: schedule.clone(),
        dedup: dedup.clone(),
    }
    .encode();
    let log_state =
        LogState::from_compacted(core::num::NonZeroU64::new(1).unwrap(), cs, schedule, dedup, true);
    let r = Replica::from_parts(
        validated,
        log_state,
        Store::new(cfg.content_cache_cap()),
        1,
        false,
        Reservation::recovered(None).unwrap(),
        1,
        StartupKind::Fresh,
        Timestamp(0),
    );
    assert_eq!(r.metrics().in_flight_slots, 4);
    assert_eq!(r.peer_incarnations.as_ref().and_then(|m| m.0.get(&NodeId(1))), Some(&5));
}
