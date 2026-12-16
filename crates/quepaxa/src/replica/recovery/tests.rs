//! One test per transition of `Phase` and `CatchUp`.

use alloc::collections::BTreeSet;

use super::{CatchUp, Phase};
use crate::types::{NodeId, Timestamp};

const ME: NodeId = NodeId(0);
const MEMBERS: [NodeId; 3] = [NodeId(0), NodeId(1), NodeId(2)];

fn recovering() -> Phase {
    let mut p = Phase::start(true, Timestamp(0));
    p.probed(Some(Timestamp(10)));
    p
}

#[test]
fn a_fresh_start_is_live_and_a_restart_recovering() {
    assert_eq!(Phase::start(false, Timestamp(5)), Phase::Live);
    let p = Phase::start(true, Timestamp(5));
    assert_eq!(p, Phase::Recovering { probe_at: Timestamp(5), answered: BTreeSet::new() });
    assert!(!p.fenced());
}

#[test]
fn a_probe_with_someone_to_ask_sets_the_timer() {
    let p = recovering();
    assert_eq!(p, Phase::Recovering { probe_at: Timestamp(10), answered: BTreeSet::new() });
    assert_eq!(p.probe_at(), Some(Timestamp(10)));
}

#[test]
fn a_probe_with_nobody_to_ask_ends_recovery() {
    let mut p = Phase::start(true, Timestamp(0));
    p.probed(None);
    assert_eq!(p, Phase::Live);
    assert_eq!(p.probe_at(), None);
}

#[test]
fn a_live_replica_never_recovers_again() {
    let mut p = Phase::Live;
    p.probed(Some(Timestamp(10)));
    p.answered(NodeId(1));
    p.check(ME, &MEMBERS);
    assert_eq!(p, Phase::Live);
}

#[test]
fn probing_again_keeps_the_answers_and_moves_the_timer() {
    let mut p = recovering();
    p.answered(NodeId(1));
    p.probed(Some(Timestamp(20)));
    assert_eq!(p, Phase::Recovering { probe_at: Timestamp(20), answered: BTreeSet::from([NodeId(1)]) });
}

#[test]
fn an_answer_is_counted_only_while_recovering() {
    let mut p = recovering();
    p.answered(NodeId(2));
    assert_eq!(p, Phase::Recovering { probe_at: Timestamp(10), answered: BTreeSet::from([NodeId(2)]) });
    let mut live = Phase::Live;
    live.answered(NodeId(2));
    assert_eq!(live, Phase::Live);
}

#[test]
fn a_majority_counting_this_replica_ends_recovery() {
    let mut p = recovering();
    p.check(ME, &MEMBERS);
    assert!(matches!(p, Phase::Recovering { .. }), "this replica alone is no majority");
    p.answered(NodeId(1));
    p.check(ME, &MEMBERS);
    assert_eq!(p, Phase::Live);
}

#[test]
fn answers_from_outside_the_members_do_not_count() {
    let mut p = recovering();
    p.answered(NodeId(7));
    p.answered(NodeId(8));
    p.check(ME, &MEMBERS);
    assert!(matches!(p, Phase::Recovering { .. }));
}

#[test]
fn fencing_ends_every_phase_for_good() {
    for mut p in [recovering(), Phase::Live] {
        p.fence();
        assert!(p.fenced());
        p.probed(Some(Timestamp(30)));
        p.answered(NodeId(1));
        p.check(ME, &MEMBERS);
        assert_eq!(p, Phase::Fenced);
        assert_eq!(p.probe_at(), None);
    }
}

#[test]
fn the_most_advanced_peer_is_remembered() {
    let mut c = CatchUp::default();
    c.heard(NodeId(1), 5);
    c.heard(NodeId(2), 3);
    assert!(c.ahead_of(4) && !c.ahead_of(5));
    assert!(c.behind(3, false) && !c.behind(4, false), "one slot ahead comes with the traffic");
    assert!(c.behind(4, true) && !c.behind(5, true), "outside the membership, even one slot ahead is behind");
    c.heard(NodeId(2), 9);
    assert_eq!(c.installed(0), Some(NodeId(2)));
}

#[test]
fn a_request_is_due_again_after_the_interval() {
    let mut c = CatchUp::default();
    assert!(c.due(Timestamp(0), 10));
    c.requested(NodeId(1), Timestamp(5));
    assert!(!c.due(Timestamp(14), 10));
    assert!(c.due(Timestamp(15), 10));
}

#[test]
fn a_page_from_the_peer_asked_asks_it_for_the_next_while_behind() {
    let mut c = CatchUp::default();
    c.heard(NodeId(1), 100);
    c.requested(NodeId(1), Timestamp(5));
    assert_eq!(c.page(NodeId(1), false, 50, false, Timestamp(6)), Some(NodeId(1)));
    c.requested(NodeId(1), Timestamp(6));
    assert_eq!(c.page(NodeId(1), false, 99, false, Timestamp(7)), None, "caught up");
    assert!(c.due(Timestamp(7), 10), "nothing in flight");
    c.requested(NodeId(1), Timestamp(7));
    assert_eq!(c.page(NodeId(1), false, 99, true, Timestamp(8)), Some(NodeId(1)), "outside keeps going");
    c.requested(NodeId(1), Timestamp(8));
    assert_eq!(c.page(NodeId(1), false, 100, true, Timestamp(9)), None, "outside caught up");
}

#[test]
fn an_empty_page_leaves_the_request_to_the_timer() {
    let mut c = CatchUp::default();
    c.heard(NodeId(1), 100);
    c.requested(NodeId(1), Timestamp(5));
    assert_eq!(c.page(NodeId(1), true, 50, false, Timestamp(8)), None);
    assert!(!c.due(Timestamp(17), 10));
    assert!(c.due(Timestamp(18), 10));
}

#[test]
fn a_page_from_another_peer_leaves_the_request_alone() {
    let mut c = CatchUp::default();
    c.heard(NodeId(1), 100);
    c.requested(NodeId(1), Timestamp(5));
    assert_eq!(c.page(NodeId(2), false, 50, false, Timestamp(6)), None);
    assert!(!c.due(Timestamp(6), 10));
}

#[test]
fn a_snapshot_ends_the_request_and_asks_a_peer_still_ahead() {
    let mut c = CatchUp::default();
    c.heard(NodeId(1), 100);
    c.requested(NodeId(2), Timestamp(5));
    assert_eq!(c.installed(100), None, "the snapshot reached the peer");
    assert!(c.due(Timestamp(5), 10));
    assert_eq!(c.installed(60), Some(NodeId(1)));
}

#[test]
fn the_timer_retries_only_while_behind() {
    let mut c = CatchUp::default();
    let deadline = |c: &CatchUp, committed, outside, now, interval| {
        c.deadline_with(committed, outside, if outside { 0 } else { 1 }, None, now, interval)
    };
    assert_eq!(deadline(&c, 0, false, Timestamp(3), 10), None);
    c.heard(NodeId(1), 100);
    assert_eq!(deadline(&c, 98, false, Timestamp(3), 10), Some(Timestamp(3)));
    assert_eq!(deadline(&c, 99, false, Timestamp(3), 10), None);
    assert_eq!(deadline(&c, 99, true, Timestamp(3), 10), Some(Timestamp(3)));
    assert_eq!(deadline(&c, 100, true, Timestamp(3), 10), None);
    c.requested(NodeId(1), Timestamp(5));
    assert_eq!(deadline(&c, 50, false, Timestamp(6), 10), Some(Timestamp(15)));
}

#[test]
fn a_retry_prefers_the_most_advanced_peer_and_else_the_read_mark() {
    let mut c = CatchUp::default();
    let retry = |c: &CatchUp, committed, outside, now, interval, read_from: fn() -> Option<NodeId>| {
        c.retry_with(committed, outside, if outside { 0 } else { 1 }, None, now, interval, read_from)
    };
    c.heard(NodeId(1), 100);
    c.requested(NodeId(2), Timestamp(0));
    fn read() -> Option<NodeId> {
        Some(NodeId(3))
    }
    fn no_read() -> Option<NodeId> {
        None
    }
    assert_eq!(retry(&c, 50, false, Timestamp(5), 10, read), None, "not due");
    assert_eq!(retry(&c, 50, false, Timestamp(10), 10, read), Some(NodeId(1)));
    assert_eq!(retry(&c, 99, false, Timestamp(10), 10, read), Some(NodeId(3)), "caught up with the peers");
    assert_eq!(retry(&c, 99, false, Timestamp(10), 10, no_read), None);
    assert_eq!(retry(&c, 99, true, Timestamp(10), 10, no_read), Some(NodeId(1)), "outside is still behind");
}

#[test]
fn quiet_one_slot_behind_uses_quiet_timer_after_last_commit() {
    let mut c = CatchUp::default();
    c.heard(NodeId(1), 100);
    // Once committed previously, 1 slot behind triggers catch-up only after `retransmit_interval` quiet.
    let quiet = Timestamp(20);
    assert_eq!(c.deadline_with(99, false, 4, Some(quiet), Timestamp(25), 10), Some(Timestamp(30)));
    assert_eq!(
        c.retry_with(99, false, 4, Some(quiet), Timestamp(29), 10, || None),
        None,
        "waits for quiet interval before catching up final slot"
    );
    assert_eq!(c.retry_with(99, false, 4, Some(quiet), Timestamp(30), 10, || None), Some(NodeId(1)));
}

#[test]
fn advanced_clears_deferred_only_once_caught_up_and_catch_up_lag_uses_strict_window() {
    let mut c = CatchUp::default();
    c.heard(NodeId(1), 5);
    c.defer(Timestamp(100));

    // Still behind (5 > 2 + 1): advanced must keep Deferred timer at 150, not reset to now (105).
    c.advanced(2, false);
    assert_eq!(c.deadline_with(2, false, 1, None, Timestamp(105), 50), Some(Timestamp(150)));

    // Caught up (5 <= 4 + 1): advanced clears Deferred to Idle, so a new lead fires at now (105).
    c.advanced(4, false);
    c.heard(NodeId(1), 10);
    assert_eq!(c.deadline_with(4, false, 1, None, Timestamp(105), 50), Some(Timestamp(105)));

    let mut r = crate::replica::tests::replica_as(0);
    r.pacing.note_committed(Timestamp(100));
    let interval = r.cfg.retransmit_interval_ns();
    r.now = Timestamp(100).after(interval - 1);
    assert_eq!(r.catch_up_lag(), r.catch_up_window());
    r.now = Timestamp(100).after(interval);
    assert_eq!(r.catch_up_lag(), 1);
}
