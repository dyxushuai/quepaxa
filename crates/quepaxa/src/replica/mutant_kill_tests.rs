//! Targeted unit tests closing mutation gaps in log, log_state, replay, and messages.

use alloc::vec;
use alloc::vec::Vec;
use bytes::Bytes;

use super::log_state::LogState;
use super::tests::proposal;
use super::*;
use crate::api::{Action, Config, Input};
use crate::batch::{self, DataId, Item, Kind};
use crate::codec::{Body, Envelope, Message};
use crate::core_state::CoreState;
use crate::dedup::Dedup;
use crate::durable::Record;
use crate::recorder::Register;
use crate::schedule::Schedule;
use crate::types::{MAX_SLOT, MAX_STEP, NodeId, ProposalId, Slot, Timestamp};

fn dummy_data(seq: u64) -> (DataId, Bytes) {
    let entry = crate::batch::Entry {
        origin: NodeId(0),
        incarnation: 1,
        id: ProposalId(seq + 1),
        payload: Bytes::from_static(b"payload"),
    };
    let bytes = batch::encode(&[Item { entry, kind: Kind::App }]);
    (DataId { origin: NodeId(0), incarnation: 1, seq }, bytes)
}

#[test]
fn log_state_slot_bounds_counts_and_advance_held() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let cfg = Config::new([3; 16], NodeId(0), members, [9; 32]);
    let mut ls = LogState::recover(&cfg, []).unwrap().log_state;
    assert!(ls.is_valid_slot(Slot(MAX_SLOT)));
    assert!(!ls.is_valid_slot(Slot(MAX_SLOT + 1)));
    assert!(!ls.has_decided_at_or_above(0));
    assert_eq!(ls.register_count(), 0);
    assert_eq!(ls.log_count(), 0);

    let p0 = proposal(1, 0, 1);
    let rec = ls.record(Slot(1), 1, p0.clone());
    assert!(rec.record.is_some());
    assert_eq!(ls.register_count(), 1);

    ls.learn_slot(Slot(0), p0);
    assert!(ls.advance_committed(NodeId(0), |_| {}));
    assert_eq!(ls.log_count(), 1);
    assert!(ls.has_decided_at_or_above(0));
    assert!(!ls.has_decided_at_or_above(1));

    // advance_held returns false when blocked on content or already caught up to committed.
    assert!(!ls.advance_held(true, |_| false));
    assert!(ls.advance_held(true, |_| true));
    assert!(!ls.advance_held(true, |_| true));
}

#[test]
fn replay_recover_validates_bounds_snapshot_order_and_was_member() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut cfg = Config::new([3; 16], NodeId(0), members.clone(), [9; 32]);
    let base_reg = Register { step: MAX_STEP, first: None, agg: None, prev_agg: None };

    let genesis = |c: &Config| Record::Genesis(super::log_state::genesis_meta(c)).encode().into_bytes();
    assert!(
        LogState::recover(
            &cfg,
            [genesis(&cfg), Record::Recorder { slot: Slot(0), reg: base_reg.clone() }.encode().into_bytes()]
        )
        .is_ok()
    );
    assert!(
        LogState::recover(
            &cfg,
            [
                genesis(&cfg),
                Record::Recorder { slot: Slot(MAX_SLOT), reg: Register::default() }.encode().into_bytes()
            ]
        )
        .is_ok()
    );
    for bad in [
        Record::Recorder { slot: Slot(0), reg: Register { step: MAX_STEP + 1, ..base_reg.clone() } },
        Record::Recorder { slot: Slot(0), reg: Register { step: MAX_STEP + 2, ..base_reg } },
        Record::Recorder { slot: Slot(MAX_SLOT + 1), reg: Register::default() },
        Record::Recorder { slot: Slot(MAX_SLOT + 2), reg: Register::default() },
        Record::Decided { slot: Slot(MAX_SLOT + 1), proposal: proposal(1, 0, 1) },
        Record::Decided { slot: Slot(MAX_SLOT + 2), proposal: proposal(1, 0, 1) },
    ] {
        assert!(LogState::recover(&cfg, [genesis(&cfg), bad.encode().into_bytes()]).is_err());
    }
    assert!(
        LogState::recover(
            &cfg,
            [
                genesis(&cfg),
                Record::Decided { slot: Slot(MAX_SLOT), proposal: proposal(1, 0, 1) }.encode().into_bytes()
            ]
        )
        .is_ok()
    );

    let good_leaders = cfg.leaders();
    let bad_leaders = vec![NodeId(2), NodeId(1), NodeId(0)];
    let snap = |next: u64, leaders: Vec<NodeId>, sched_members: Vec<NodeId>| {
        let cs = CoreState {
            cluster_id: cfg.cluster_id,
            next,
            leaders,
            schedule: Schedule::with_order(sched_members),
            dedup: Dedup::default(),
        }
        .encode();
        Record::Compacted { through: Slot(next - 1), was_member: false, core_state: cs }.encode().into_bytes()
    };
    let rec_desc = LogState::recover(
        &cfg,
        [
            genesis(&cfg),
            snap(10, good_leaders.clone(), members.clone()),
            snap(5, bad_leaders.clone(), members.clone()),
            snap(10, bad_leaders.clone(), members.clone()),
        ],
    )
    .expect("higher snapshot wins over older or equal ones");
    assert_eq!(rec_desc.log_state.floor(), 10);

    let rec_asc = LogState::recover(
        &cfg,
        [
            genesis(&cfg),
            snap(5, bad_leaders, members.clone()),
            snap(10, good_leaders.clone(), members.clone()),
        ],
    )
    .expect("strictly newer snapshot replaces older one");
    assert_eq!(rec_asc.log_state.floor(), 10);

    cfg.id = NodeId(9);
    let outside_empty = LogState::recover(&cfg, []).unwrap();
    assert!(!outside_empty.log_state.was_member());

    let mut joined_sched = Schedule::with_order(members.clone());
    joined_sched.reconfigure(Slot(0), 0, vec![NodeId(0), NodeId(1), NodeId(9)]);
    let joined_snap = Record::Compacted {
        through: Slot(69),
        was_member: false,
        core_state: CoreState {
            cluster_id: cfg.cluster_id,
            next: 70,
            leaders: good_leaders,
            schedule: joined_sched,
            dedup: Dedup::default(),
        }
        .encode(),
    }
    .encode()
    .into_bytes();
    let outside_in_sched = LogState::recover(&cfg, [genesis(&cfg), joined_snap]).unwrap();
    assert!(outside_in_sched.log_state.was_member());

    let reg_rec = Record::Recorder { slot: Slot(0), reg: Register::default() }.encode().into_bytes();
    let outside_with_reg = LogState::recover(&cfg, [genesis(&cfg), reg_rec]).unwrap();
    assert!(outside_with_reg.log_state.was_member());
}

#[test]
fn advance_committed_and_on_message_branches() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let drain = |r: &mut Replica| {
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        out
    };
    let encode_msg = |from: u32, to: u32, commit_index: u64, body: Body| {
        let env = Envelope {
            cluster_id: super::tests::r_wire_id(),
            from: NodeId(from),
            to: NodeId(to),
            commit_index,
            from_incarnation: 1,
            broadcast: false,
        };
        Input::Message(Message { env, body }.encode())
    };
    let persist_all = |r: &mut Replica| {
        let actions = drain(r);
        let mut ids = Vec::new();
        for a in &actions {
            if let Action::Persist { id, .. } = a {
                ids.push(*id);
            }
        }
        for id in ids {
            r.handle(r.now, Input::Persisted(id)).unwrap();
        }
        drain(r);
    };

    for (interval, expect_timer) in [(0u64, false), (5_000_000u64, true)] {
        let mut cfg = Config::new([3; 16], NodeId(9), members.clone(), [9; 32]);
        cfg.follow_interval = (interval > 0).then(|| core::time::Duration::from_nanos(interval));
        let mut obs = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        persist_all(&mut obs);
        obs.follow.stop();
        obs.learn(Slot(0), proposal(1, 0, 1), false, Some(NodeId(0)), true);
        persist_all(&mut obs);
        assert_eq!(obs.log_state.committed(), 1);
        assert_eq!(obs.follow.deadline(true, 1).is_some(), expect_timer);
        assert_eq!(obs.next_deadline().is_some(), expect_timer);
    }

    let mut obs_cfg = Config::new([3; 16], NodeId(9), members.clone(), [9; 32]);
    obs_cfg.follow_interval = Some(core::time::Duration::from_millis(10));
    obs_cfg.retransmit_interval = core::time::Duration::from_millis(1);
    let mut obs = Replica::bootstrap(obs_cfg, Timestamp(0)).unwrap();
    persist_all(&mut obs);

    // Outside self-send and wrong destination are rejected; unknown peers on an outside replica
    // are accepted for discovery (`known == outside || ...`), then validated on members below.
    obs.handle(Timestamp(2), encode_msg(9, 9, 0, Body::CatchUp { from: Slot(0) })).unwrap();
    obs.handle(Timestamp(3), encode_msg(0, 1, 0, Body::CatchUp { from: Slot(0) })).unwrap();
    assert_eq!(obs.metrics().messages_rejected, 2);
    drain(&mut obs);

    let lag = obs.cfg.as_config().max_in_flight_slots as u64;
    obs.handle(
        Timestamp(5_000_000),
        encode_msg(0, 9, lag + 1, Body::RttProbe { incarnation: 1, sent: 1, commit: 0, table: Vec::new() }),
    )
    .unwrap();
    assert!(!drain(&mut obs).is_empty(), "control msg triggers outside catch-up");
    assert!(obs.seen.is_empty(), "outside replica must not record seen slots");

    let sent_to = |actions: Vec<Action>| -> Option<NodeId> {
        actions.into_iter().find_map(|a| match a {
            Action::Send(o) => Some(o.to),
            _ => None,
        })
    };
    let mut obs_follow = Replica::bootstrap(obs.cfg.as_config().clone(), Timestamp(0)).unwrap();
    persist_all(&mut obs_follow);
    obs_follow
        .handle(
            Timestamp(6_000_000),
            encode_msg(0, 9, 0, Body::Entries { first: Slot(0), proposals: vec![], content: vec![] }),
        )
        .unwrap();
    drain(&mut obs_follow);
    obs_follow.now = Timestamp(20_000_000);
    obs_follow.handle_timeout(Timestamp(20_000_000)).unwrap();
    assert_eq!(sent_to(drain(&mut obs_follow)), Some(NodeId(0)));

    // Unpolled peer 2 delivering non-empty Entries even with commit_index == 0 switches preferred peer
    // directly to 2 (otherwise Poll::Primary on 0 would time out and rotate to 1, not 2).
    obs_follow
        .handle(
            Timestamp(21_000_000),
            encode_msg(
                2,
                9,
                0,
                Body::Entries { first: Slot(5), proposals: vec![proposal(1, 0, 9)], content: vec![] },
            ),
        )
        .unwrap();
    drain(&mut obs_follow);
    obs_follow.handle_timeout(Timestamp(35_000_000)).unwrap();
    assert_eq!(sent_to(drain(&mut obs_follow)), Some(NodeId(2)));

    // Unpolled peer 1 delivering empty Entries with commit_index > committed switches back to peer 1.
    obs_follow
        .handle(
            Timestamp(36_000_000),
            encode_msg(1, 9, 1, Body::Entries { first: Slot(0), proposals: vec![], content: vec![] }),
        )
        .unwrap();
    drain(&mut obs_follow);
    obs_follow.handle_timeout(Timestamp(50_000_000)).unwrap();
    assert_eq!(sent_to(drain(&mut obs_follow)), Some(NodeId(1)));

    // Advance committed to 1; non-advancing empty Entries with commit_index < committed keeps peer 1.
    obs_follow.learn(Slot(0), proposal(1, 0, 1), false, Some(NodeId(0)), true);
    persist_all(&mut obs_follow);
    obs_follow
        .handle(
            Timestamp(51_000_000),
            encode_msg(2, 9, 0, Body::Entries { first: Slot(0), proposals: vec![], content: vec![] }),
        )
        .unwrap();
    drain(&mut obs_follow);
    obs_follow.handle_timeout(Timestamp(65_000_000)).unwrap();
    assert_eq!(sent_to(drain(&mut obs_follow)), Some(NodeId(1)));

    let (id, bytes) = dummy_data(5);
    obs.handle(Timestamp(66_000_000), encode_msg(0, 9, lag + 2, Body::Data { id, bytes })).unwrap();
    assert!(!drain(&mut obs).is_empty(), "Data while outside triggers catch-up when past lag");

    // PipelineTuner feed gate in `on_message` requires ALL four guards:
    // `tuner.is_some() && leads_now() && !control_or_recovery_body && committed_members.contains(&from)`.
    let make_tuned_member = |me: u32| {
        let mut cfg = Config::new([3; 16], NodeId(me), members.clone(), [9; 32]);
        cfg.tune_in_flight_slots = true;
        cfg.retransmit_interval = core::time::Duration::from_secs(1);
        let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        persist_all(&mut r);
        r.learn(Slot(0), proposal(1, 0, 1), false, Some(NodeId(0)), true);
        persist_all(&mut r);
        r
    };

    let mut non_leader = make_tuned_member(1);
    for step in 0..2u64 {
        non_leader
            .handle(
                Timestamp(100_000_000 + step * 100_000_000),
                encode_msg(2, 1, 0, Body::ReadQuery { incarnation: 1, round: step }),
            )
            .unwrap();
        drain(&mut non_leader);
    }
    assert_eq!(non_leader.window.tuner_mut().unwrap().max_peer_lag_ns(), 0);

    let mut leader = make_tuned_member(0);
    leader
        .handle(
            Timestamp(1_500_000),
            encode_msg(1, 0, lag + 5, Body::Data { id, bytes: Bytes::from_static(b"x") }),
        )
        .unwrap();
    assert!(
        !drain(&mut leader).iter().any(|a| matches!(a, Action::Send(_))),
        "member defers catch-up on Data"
    );
    for step in 0..2u64 {
        let ts = Timestamp(100_000_000 + step * 100_000_000);
        leader
            .handle(
                ts,
                encode_msg(1, 0, 0, Body::RttProbe { incarnation: 1, sent: 1, commit: 0, table: Vec::new() }),
            )
            .unwrap();
        drain(&mut leader);
        leader.handle(ts, encode_msg(99, 0, 0, Body::ReadQuery { incarnation: 1, round: step })).unwrap();
        drain(&mut leader);
    }
    assert_eq!(leader.window.tuner_mut().unwrap().max_peer_lag_ns(), 0);

    for step in 0..2u64 {
        leader
            .handle(
                Timestamp(300_000_000 + step * 100_000_000),
                encode_msg(1, 0, 0, Body::ReadQuery { incarnation: 1, round: 10 + step }),
            )
            .unwrap();
        drain(&mut leader);
    }
    assert!(leader.window.tuner_mut().unwrap().max_peer_lag_ns() > 0);
    leader
        .handle(Timestamp(500_000_000), encode_msg(99, 0, 0, Body::decided(Slot(1), proposal(1, 0, 2))))
        .unwrap();
    assert_eq!(leader.metrics().messages_rejected, 1);
    leader.handle(Timestamp(510_000_000), encode_msg(99, 0, 0, Body::CatchUp { from: Slot(0) })).unwrap();
    assert_eq!(leader.metrics().messages_rejected, 1);
    drain(&mut leader);
}

#[test]
fn on_fetch_validates_slot_bounds_nonempty_ids_and_metrics() {
    let mut r = super::tests::replica_as(0);
    let (id, bytes) = dummy_data(1);
    r.custody.insert_test_batch(id, bytes);
    r.on_fetch(NodeId(1), Slot(MAX_SLOT), alloc::vec![id]);
    r.on_fetch(NodeId(1), Slot(MAX_SLOT), alloc::vec![id]);
    assert_eq!((r.metrics().fetches_served, r.metrics().messages_rejected), (2, 0));
    r.on_fetch(NodeId(1), Slot(0), Vec::new());
    assert_eq!(r.metrics().messages_rejected, 1);
    r.on_fetch(NodeId(1), Slot(MAX_SLOT + 1), alloc::vec![id]);
    r.on_fetch(NodeId(1), Slot(MAX_SLOT + 1), alloc::vec![id]);
    assert_eq!((r.metrics().fetches_served, r.metrics().messages_rejected), (2, 3));
}

#[test]
fn submit_exact_outstanding_bytes_cap_and_park_request_window_and_prune() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut cfg = Config::new([3; 16], NodeId(0), members, [9; 32]);
    cfg.max_batch_bytes = 64;
    cfg.max_outstanding_bytes = Some(64);
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    let Action::Persist { id, .. } = out.pop().unwrap() else { panic!("expected Persist") };
    r.handle(Timestamp(0), Input::Persisted(id)).unwrap();
    r.poll_actions(&mut out);

    // Each 7-byte payload has weight 25 + 7 = 32; two hit exact cap 64, third is Busy.
    assert!(r.propose(Timestamp(1), Bytes::from_static(b"1234567")).is_ok());
    r.poll_actions(&mut out);
    assert!(r.propose(Timestamp(1), Bytes::from_static(b"abcdefg")).is_ok());
    r.poll_actions(&mut out);
    assert_eq!(r.propose(Timestamp(1), Bytes::from_static(b"x")), Err(crate::api::Error::Busy));

    // park_request rejects out-of-window slots (>= committed + 4 * window).
    let mut r2 = super::tests::replica_as(1);
    let (d1, b1) = dummy_data(10);
    let (d2, b2) = dummy_data(11);
    let mk_ref_prop = |id: DataId, bytes: &Bytes, seq: u64| {
        let r_ref = crate::batch::Ref { id, len: bytes.len() as u32, crc: crate::crc::crc32c(bytes) };
        let value = batch::encode_pieces(&[batch::Piece::Ref(r_ref)]);
        (
            crate::proposal::Proposal {
                priority: 1,
                key: crate::proposal::ValueKey { origin: NodeId(0), incarnation: 1, seq },
                value,
            },
            r_ref,
        )
    };
    let (p_far, ref_far) = mk_ref_prop(d1, &b1, 10);
    r2.park_request(Slot(4 * r2.window()), NodeId(0), 1, 4, p_far.clone(), &[ref_far]);
    assert_eq!(r2.metrics().parked_requests, 0);

    // prune_parked_below drops slots strictly below committed and retains slots >= committed.
    let (p_keep, ref_keep) = mk_ref_prop(d2, &b2, 11);
    r2.park_request(Slot(1), NodeId(0), 1, 4, p_far.clone(), &[ref_far]);
    r2.park_request(Slot(2), NodeId(0), 1, 4, p_keep.clone(), &[ref_keep]);
    assert!(r2.custody.parked_value(Slot(1), p_far.key).is_some());
    assert!(r2.custody.parked_value(Slot(2), p_keep.key).is_some());
    r2.custody.prune_parked_below(2, |_| false);
    assert!(r2.custody.parked_value(Slot(1), p_far.key).is_none());
    assert!(r2.custody.parked_value(Slot(2), p_keep.key).is_some());
}

#[test]
fn pacing_seeding_clear_and_window_policy_tuner_reset() {
    let mut p = super::pacing::Pacing::default();
    assert!(p.can_seed_rtt());
    p.seed(5_000);
    assert!(p.can_seed_rtt());
    assert!(p.is_rtt_seeded());
    p.note_request_rtt(1_000, false, 10_000, 100_000);
    assert!(!p.can_seed_rtt(), "observed RTT must block further seeding");
    let observed = p.request_rtt();
    assert_eq!(observed, Some(4_500));
    p.seed(50_000);
    assert_eq!(p.request_rtt(), observed);
    assert!(!p.is_rtt_seeded());

    p.note_slot_started(Timestamp(42));
    assert_eq!(p.last_slot_started(), Some(Timestamp(42)));
    p.clear_slot_started();
    assert_eq!(p.last_slot_started(), None);

    let fixed = super::window::WindowPolicy::new(8, 1024, false, Timestamp(0));
    assert!(fixed.tuner().is_none());

    let mut tuned = super::window::WindowPolicy::new(8, 1024, true, Timestamp(0));
    assert!(tuned.tuner().is_some());
    tuned.set_active(4, Timestamp(10));
    assert_eq!(tuned.active(), 4);
    tuned.reset_on_lost_lead(Timestamp(20));
    assert_eq!(tuned.active(), 1);
    assert_eq!(tuned.tuner().unwrap().current(), 1);
}
