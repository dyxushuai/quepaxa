//! Direct unit tests for [`LogState`], [`Watermarks`], [`SnapshotFloor`], and replay.

use super::*;
use crate::api::{Config, Error};
use crate::batch::{self, Entry, Item, Kind};
use crate::core_state::CoreState;
use crate::proposal::LEADER_PRIORITY;
use crate::types::NodeId;

fn members() -> Vec<NodeId> {
    alloc::vec![NodeId(0), NodeId(1), NodeId(2)]
}

fn cfg() -> Config {
    Config::new([7; 16], NodeId(0), members(), [9; 32])
}

fn fresh_state(me: NodeId) -> LogState {
    let mut c = cfg();
    c.id = me;
    LogState::recover(&c, []).unwrap().log_state
}

fn app_proposal(origin: u32, inc: u64, seq: u64, payload: &'static [u8]) -> Proposal {
    let entry = Entry {
        origin: NodeId(origin),
        incarnation: inc,
        id: ProposalId(seq),
        payload: Bytes::from_static(payload),
    };
    let value = batch::encode(&[Item { kind: Kind::App, entry }]);
    Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey { origin: NodeId(origin), incarnation: inc, seq },
        value,
    }
}

#[test]
fn watermark_invariants_hold_across_learn_emit_compact_and_snapshot() {
    let mut ls = fresh_state(NodeId(0));
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (0, 0, 0, 0));
    ls.check_invariants(NodeId(0)).unwrap();

    // Learn slot 1 out of order: committed stays 0.
    let p1 = app_proposal(0, 1, 1, b"s1");
    assert!(ls.can_learn(Slot(1)));
    ls.learn_slot(Slot(1), p1);
    assert!(!ls.advance_committed(NodeId(0), |_| {}));
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (0, 0, 0, 0));
    ls.check_invariants(NodeId(0)).unwrap();

    // Learn slot 0: committed jumps to 2, held stays 0 until advance_held, then catches up.
    let p0 = app_proposal(0, 1, 0, b"s0");
    ls.learn_slot(Slot(0), p0);
    assert!(ls.advance_committed(NodeId(0), |_| {}));
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (0, 0, 0, 2));

    // Only slot 0 is ready in custody -> held becomes 1, emitted can only reach 1.
    let s0_val = ls.decision_value(Slot(0)).unwrap().clone();
    let tip = ls.advance_held(true, |v| *v == s0_val);
    assert_eq!(tip.map(|(s, _, _)| s), Some(Slot(0)));
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (0, 0, 1, 2));

    let (slot, _, val) = ls.next_emittable().unwrap();
    assert_eq!(slot, Slot(0));
    let expanded = batch::decode_expanded(&val, |_| unreachable!("inline")).map_err(|_| ());
    let e0 = ls.emit_slot(NodeId(0), 1, expanded);
    assert_eq!(e0.items.len(), 1);
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (0, 1, 1, 2));

    // Compact through slot 0 -> floor becomes 1.
    let core = ls.core_state(members());
    assert_eq!(ls.compact(Slot(0), core.clone(), &members(), &members()), Ok(Some(1)));
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (1, 1, 1, 2));
    assert!(!ls.contains_decided(Slot(0)));
    assert!(ls.contains_decided(Slot(1)));
    // Repeated compaction through the same slot is a no-op.
    assert_eq!(ls.compact(Slot(0), core, &members(), &members()), Ok(None));
    ls.check_invariants(NodeId(0)).unwrap();

    // Compacting past emitted is rejected.
    let bad_core = CoreState {
        next: 2,
        leaders: members(),
        schedule: ls.applied_schedule().clone(),
        dedup: ls.dedup().clone(),
    }
    .encode();
    assert_eq!(ls.compact(Slot(1), bad_core, &members(), &members()), Err(Error::InvalidCoreState));

    // Install snapshot past emitted (through slot 3 -> next = 4): all watermarks jump to 4.
    let mut snap_sched = Schedule::with_order(members());
    for s in 0..4 {
        snap_sched.observe(Slot(s), NodeId(0), BatchKind::Normal);
    }
    let snap_core =
        CoreState { next: 4, leaders: members(), schedule: snap_sched, dedup: Dedup::default() }.encode();
    let installed =
        ls.install_snapshot(Slot(3), snap_core, &members(), &members(), NodeId(0)).unwrap().unwrap();
    assert_eq!(installed.next, 4);
    assert!(installed.committed_advanced);
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (4, 4, 4, 4));
    assert!(!ls.contains_decided(Slot(1)));
    ls.check_invariants(NodeId(0)).unwrap();
}

#[test]
fn snapshot_floor_compacted_record_tracks_zero_vs_non_zero() {
    let mut ls = fresh_state(NodeId(0));
    assert!(
        ls.checkpoint_records(1, None, core::iter::empty())
            .iter()
            .all(|b| { !matches!(Record::decode(b).unwrap(), Record::Compacted { .. }) })
    );

    let p0 = app_proposal(0, 1, 0, b"a");
    ls.learn_slot(Slot(0), p0);
    ls.advance_committed(NodeId(0), |_| {});
    ls.advance_held(false, |_| true);
    let (_, _, val) = ls.next_emittable().unwrap();
    let expanded = batch::decode_expanded(&val, |_| unreachable!("inline")).map_err(|_| ());
    ls.emit_slot(NodeId(0), 1, expanded);
    let core = ls.core_state(members());
    ls.compact(Slot(0), core.clone(), &members(), &members()).unwrap();

    let records = ls.checkpoint_records(2, Some(7), core::iter::empty());
    let decoded: Vec<Record> = records.iter().map(|b| Record::decode(b).unwrap()).collect();
    assert!(
        decoded
            .iter()
            .any(|r| matches!(r, Record::Compacted { through: Slot(0), core_state } if *core_state == core))
    );
    assert!(decoded.iter().any(|r| matches!(r, Record::Reservation { through: Slot(7) })));
}

#[test]
fn emit_slot_deduplicates_entries_and_updates_applied_schedule() {
    let mut ls = fresh_state(NodeId(0));
    let p0 = app_proposal(1, 1, 0, b"dup");
    let p1 = app_proposal(1, 1, 0, b"dup");
    ls.learn_slot(Slot(0), p0);
    ls.learn_slot(Slot(1), p1);
    ls.advance_committed(NodeId(0), |_| {});
    ls.advance_held(false, |_| true);

    for s in 0..2u64 {
        let (slot, _, val) = ls.next_emittable().unwrap();
        assert_eq!(slot, Slot(s));
        let expanded = batch::decode_expanded(&val, |_| unreachable!("inline")).map_err(|_| ());
        let out = ls.emit_slot(NodeId(0), 1, expanded);
        assert_eq!(out.items.len(), usize::from(s == 0));
    }
    assert!(ls.dedup().contains(NodeId(1), 1, ProposalId(0)));
    assert_eq!(ls.emitted(), 2);
}

#[test]
fn classify_request_and_high_water_cover_compacted_decided_window_and_registers() {
    let mut ls = fresh_state(NodeId(0));
    let p = app_proposal(0, 1, 0, b"req");
    assert_eq!(ls.high_water(), 0);
    assert!(matches!(
        ls.classify_request(Slot(0), 4, &p, 4, false),
        Ok(RequestTarget::Active { needs_pin: false })
    ));
    let rec = ls.record(Slot(2), 4, p.clone());
    assert!(rec.record.is_some());
    assert_eq!(ls.high_water(), 3);
    assert!(ls.is_slot_occupied(Slot(2)));

    // Compact past slot 0 -> slot 0 classifies as Compacted, high_water is max(reg+1, floor).
    ls.learn_slot(Slot(0), p.clone());
    ls.advance_committed(NodeId(0), |_| {});
    ls.advance_held(false, |_| true);
    let (_, _, val) = ls.next_emittable().unwrap();
    let expanded = batch::decode_expanded(&val, |_| unreachable!("inline")).map_err(|_| ());
    ls.emit_slot(NodeId(0), 1, expanded);
    let core = ls.core_state(members());
    ls.compact(Slot(0), core, &members(), &members()).unwrap();

    assert!(matches!(
        ls.classify_request(Slot(0), 4, &p, 4, false),
        Ok(RequestTarget::Compacted { through: Slot(0) })
    ));
    assert!(matches!(ls.catch_up_proposals(Slot(0)), CatchUpSlots::Compacted { through: Slot(0) }));
    assert!(matches!(ls.classify_request(Slot(100), 4, &p, 4, false), Ok(RequestTarget::OutOfWindow)));
    assert!(ls.classify_request(Slot(MAX_SLOT + 1), 4, &p, 4, false).is_err());
    assert!(ls.classify_request(Slot(1), MAX_STEP + 1, &p, 4, false).is_err());
    assert_eq!(ls.high_water(), 3);
}

#[test]
fn compact_past_corrupt_mismatched_slot_keeps_floor_le_held() {
    let mut ls = fresh_state(NodeId(0));
    let p0 = app_proposal(0, 1, 0, b"corrupt");
    ls.learn_slot(Slot(0), p0);
    ls.advance_committed(NodeId(0), |_| {});
    // Simulate a corrupt/mismatched slot where held stays at 0 while emit_slot skips it.
    assert_eq!(ls.held(), 0);
    let out = ls.emit_slot(NodeId(0), 1, Err(()));
    assert!(out.corrupt);
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (0, 1, 0, 1));

    let core = ls.core_state(members());
    ls.compact(Slot(0), core, &members(), &members()).unwrap();
    assert_eq!((ls.floor(), ls.emitted(), ls.held(), ls.committed()), (1, 1, 1, 1));
    ls.check_invariants(NodeId(0)).unwrap();
}

#[test]
fn was_member_becomes_sticky_when_observer_learns_its_join() {
    let mut c = cfg();
    c.id = NodeId(5);
    let mut ls = LogState::recover(&c, []).unwrap().log_state;
    assert!(!ls.was_member());
    assert!(ls.outside(NodeId(5)));

    let change = crate::schedule::encode_change(0, &[NodeId(0), NodeId(1), NodeId(5)]);
    let entry = Entry { origin: NodeId(0), incarnation: 1, id: ProposalId(0), payload: change };
    let p0 = Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey { origin: NodeId(0), incarnation: 1, seq: 0 },
        value: batch::encode(&[Item { kind: Kind::Reconfigure, entry }]),
    };
    ls.learn_slot(Slot(0), p0);
    ls.advance_committed(NodeId(5), |_| {});
    assert!(ls.was_member());
    assert!(!ls.outside(NodeId(5)));
    ls.check_invariants(NodeId(5)).unwrap();
}
