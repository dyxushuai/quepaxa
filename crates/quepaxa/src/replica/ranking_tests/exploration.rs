//! Exploring members the round trips cannot tell apart, and measuring tenures.

use super::*;

#[test]
fn a_measured_leader_explores_a_member_the_round_trips_cannot_tell_apart() {
    let mut u = explored_unit(5, &[]);
    // A recent order change does not hold exploration back: each tenure took a sustained
    // period already.
    u.placement.on_order_applied(Timestamp(SUSTAIN), HOLD, NodeId(0), NodeId(0), true);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), Some(1));
}

#[test]
fn no_exploration_before_the_tenure_is_measured() {
    let mut u = Unit::new(0, &[0, 1, 2]);
    u.led(0, 5, 5, SUSTAIN);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), None, "too few rounds");
    let mut u = Unit::new(0, &[0, 1, 2]);
    u.placement.on_restart(Timestamp(PROBE_INTERVAL), NodeId(0), false);
    u.led(0, 5, 20, SUSTAIN);
    u.round(SUSTAIN, &rows(&LAN), &ALL);
    assert_eq!(u.first(), None, "not a sustained period");
}

#[test]
fn members_the_round_trips_rank_apart_are_not_explored() {
    // 1 and 2 are 200 ms apart: each costs 20% more per write than leader 0.
    let mut u = explored_unit(5, &[]);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&three(200)), &ALL);
    assert_eq!(u.first(), None);
}

#[test]
fn a_measured_member_is_skipped_until_its_measurement_goes_stale() {
    let mut u = explored_unit(5, &[(1, 5, SUSTAIN)]);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), Some(2), "1 is measured");
    // Every member measured, alike: nothing moves.
    let mut u = explored_unit(5, &[(1, 5, SUSTAIN), (2, 5, SUSTAIN)]);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), None);
    // 1's measurement went stale: it is measured again.
    let t = 9 * HOLD;
    let mut u = Unit::new(0, &[0, 1, 2]);
    u.led(0, 5, 20, t);
    u.led(1, 5, 20, SUSTAIN);
    u.led(2, 5, 20, t);
    u.round(t, &rows(&LAN), &ALL);
    assert_eq!(u.first(), Some(1));
}

#[test]
fn a_tenure_that_began_idle_explores_only_once_its_writes_span_the_period() {
    // Leading since time zero, but writes (and samples) began ten seconds ago.
    let t = 2 * SUSTAIN;
    let mut u = Unit::new(0, &[0, 1, 2]);
    let mut l = Led::default();
    for k in 0..20 {
        l.add(5_000, Timestamp(t - 10 * PROBE_INTERVAL + k * PROBE_INTERVAL / 2));
    }
    u.placement.seed_led(NodeId(0), l);
    u.round(t, &rows(&LAN), &ALL);
    assert_eq!(u.first(), None);
}

#[test]
fn a_tenure_cut_short_is_not_a_measurement() {
    // 1 led for ten seconds only, and looked fast; 2 is measured. 1 is explored, not
    // exploited.
    let mut u = explored_unit(9, &[(2, 7, SUSTAIN)]);
    let mut l = Led::default();
    for k in 0..20 {
        l.add(1_000, Timestamp(SUSTAIN - 10 * PROBE_INTERVAL + k * PROBE_INTERVAL / 2));
    }
    u.placement.seed_led(NodeId(1), l);
    u.placement.on_order_applied(Timestamp(SUSTAIN), HOLD, NodeId(0), NodeId(0), true);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), Some(1), "explored, though within a hold");
}

#[test]
fn once_every_tied_member_is_measured_the_fastest_leads() {
    let mut u = explored_unit(9, &[(1, 5, SUSTAIN), (2, 7, SUSTAIN)]);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), Some(1));
    // Not within a hold of the last change.
    let mut u = explored_unit(9, &[(1, 5, SUSTAIN), (2, 7, SUSTAIN)]);
    u.placement.on_order_applied(Timestamp(SUSTAIN), HOLD, NodeId(0), NodeId(0), true);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), None);
}

#[test]
fn a_member_faster_by_less_than_a_tenth_is_not_worth_a_move() {
    let mut u = explored_unit(11, &[(1, 10, SUSTAIN), (2, 11, SUSTAIN)]);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), None);
    let mut u = explored_unit(12, &[(1, 10, SUSTAIN), (2, 12, SUSTAIN)]);
    u.round(SUSTAIN + PROBE_INTERVAL, &rows(&LAN), &ALL);
    assert_eq!(u.first(), Some(1));
}

#[test]
fn a_member_demoted_within_four_holds_is_not_explored() {
    // 1 was demoted by rotation; its exclusion ended a hold ago.
    let t = 5 * HOLD;
    let mut u = Unit::new(0, &[0, 1, 2]);
    u.led(0, 5, 20, t);
    u.placement.seed_exclusion(NodeId(1), Exclusion { until: Timestamp(t - HOLD), factor: 1 });
    u.round(t, &rows(&LAN), &ALL);
    assert_eq!(u.first(), Some(2), "1 was demoted too recently");
    // Four holds after its exclusion ended, it may be explored again.
    let mut u = Unit::new(0, &[0, 1, 2]);
    u.led(0, 5, 20, t);
    u.placement.seed_exclusion(NodeId(1), Exclusion { until: Timestamp(0), factor: 1 });
    u.round(t, &rows(&LAN), &ALL);
    assert_eq!(u.first(), Some(1));
}

#[test]
fn round_trips_within_a_datacenter_never_move_the_leader() {
    // Only 1 writes; round trips 0-1 and 1-2 are 0.2 ms, 0-2 is 0.8 ms (`round` takes whole
    // ms). 1 costs half of what 0 does, but 0.2 ms a write less: below the slack.
    let mut u = Unit::new(0, &[0, 1, 2]);
    let mut now = PROBE_INTERVAL;
    for _ in 0..2 * SUSTAIN / PROBE_INTERVAL {
        let at = Timestamp(now);
        u.placement.seed_rtt(NodeId(1), 200_000, at);
        u.placement.seed_rtt(NodeId(2), 800_000, at);
        u.placement.seed_table(NodeId(1), alloc::vec![(NodeId(0), 200_000), (NodeId(2), 200_000)], at);
        u.placement.seed_table(NodeId(2), alloc::vec![(NodeId(0), 800_000), (NodeId(1), 200_000)], at);
        u.placement.seed_writes(at, [(NodeId(1), 10)]);
        u.placement.tick(TickInput {
            now: at,
            me: u.me,
            incarnation: 1,
            periods: PERIODS,
            applied_members: &u.order,
            committed_order: &u.order,
            may_move: true,
            probe_peers: true,
            max_table_entries: usize::MAX,
        });
        now += PROBE_INTERVAL;
    }
    assert_eq!(u.moved(), None);
}

#[test]
fn the_writers_tail_is_sampled_under_the_leader_in_force() {
    let mut u = Unit::new(1, &[0, 1, 2]);
    u.placement.record_commit_latency(4 * MS);
    u.placement.seed_observed(NodeId(0), 6 * MS, Timestamp(3 * PROBE_INTERVAL));
    u.placement.seed_observed(NodeId(2), 8 * MS, Timestamp(3 * PROBE_INTERVAL));
    u.round(3 * PROBE_INTERVAL, &rows(&LAN), &ALL);
    let l = u.placement.led(NodeId(0)).unwrap();
    assert_eq!((l.count, l.sum), (1, 6_000));
}

#[test]
fn the_writers_tail_needs_writers_with_half_the_writes() {
    // Only this replica (1) reports a tail: exactly half the writes is enough.
    let mut u = Unit::new(1, &[0, 1, 2]);
    u.placement.record_commit_latency(4 * MS);
    u.round(3 * PROBE_INTERVAL, &rows(&LAN), &[(0, 8), (1, 8)]);
    let l = u.placement.led(NodeId(0)).map(|l| (l.count, l.sum));
    assert_eq!(l, Some((1, 4_000)));
    let mut u = Unit::new(1, &[0, 1, 2]);
    u.placement.record_commit_latency(4 * MS);
    u.round(3 * PROBE_INTERVAL, &rows(&LAN), &[(0, 9), (1, 8)]);
    assert_eq!(u.placement.led(NodeId(0)), None, "less than half the writes");
}

#[test]
fn an_application_write_on_its_way_holds_nothing_back() {
    let writes = [(0, 10), (1, 10)];
    let mut r = leader(0, &[0, 1, 2]);
    r.entries.insert_own(ProposalId(99), Timestamp(0), Kind::App);
    rounds(&mut r, PROBE_INTERVAL, SUSTAIN / PROBE_INTERVAL + 1, &rows(&three(50)), &writes);
    assert_eq!(moved(&r).map(|o| o[0]), Some(1));
}
