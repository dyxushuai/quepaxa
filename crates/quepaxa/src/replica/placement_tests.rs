//! Leader placement measurement: round-trip probes, write counts, and commit-tail sampling.

use alloc::vec::Vec;
use bytes::Bytes;

use super::placement::{ACTIVE_FOR, PROBE_INTERVAL, Periods, Placement, RttProbeInput, TickInput};
use super::tests::{announce, from_peer, r_wire, replica_as};
use super::*;
use crate::api::{Action, Config, Input, PlacementConfig, RttSource};
use crate::batch::{self, Entry, Item, Kind};
use crate::codec::Body;
use crate::proposal::{Proposal, ValueKey};
use crate::types::{NodeId, PersistId, ProposalId, Slot, Timestamp};

const MS: u64 = 1_000_000;
const PERIODS: Periods = Periods { sustain: 180 * PROBE_INTERVAL, hold: 600 * PROBE_INTERVAL };
const MEMBERS: [NodeId; 3] = [NodeId(0), NodeId(1), NodeId(2)];

fn placed(me: u32) -> Replica {
    let mut cfg = Config::new([3; 16], NodeId(me), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [9; 32]);
    cfg.placement = Some(PlacementConfig::default());
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    r.handle(Timestamp(0), Input::Persisted(PersistId(0))).unwrap();
    r.poll_actions(&mut out);
    r
}

fn new_placement(now: u64) -> Placement {
    Placement::new(Timestamp(now), NodeId(0))
}

fn app_writes(origins: &[u32]) -> Vec<Item> {
    origins
        .iter()
        .enumerate()
        .map(|(i, &o)| Item {
            entry: Entry {
                origin: NodeId(o),
                incarnation: 1,
                id: ProposalId(i as u64),
                payload: Bytes::from_static(b"w"),
            },
            kind: Kind::App,
        })
        .collect()
}

fn tick_at(p: &mut Placement, now: u64) -> Vec<(NodeId, Body)> {
    p.tick(TickInput {
        now: Timestamp(now),
        me: NodeId(0),
        incarnation: 1,
        periods: PERIODS,
        applied_members: &MEMBERS,
        committed_order: &MEMBERS,
        may_move: true,
        probe_peers: true,
        max_table_entries: usize::MAX,
    })
    .probes
}

fn unit_answer(p: &mut Placement, from: u32, sent: u64, at: u64) {
    p.seed_awaiting(NodeId(from), [sent]);
    p.on_rtt_reply(Timestamp(at), 1, NodeId(from), 1, sent);
}

/// A probe as sent: to whom, sent when, with what table.
type Sent = (NodeId, u64, Vec<(NodeId, u64)>);

/// The `RttProbe`s among `out`.
fn probes(out: &[Action]) -> Vec<Sent> {
    out.iter()
        .filter_map(|a| match a {
            Action::Send(o) => {
                let to = o.to;
                Some(
                    crate::codec::Packet::decode(&o.frame.to_bytes(), &r_wire())
                        .ok()?
                        .bodies
                        .into_iter()
                        .filter_map(move |b| match b {
                            Body::RttProbe { sent, table, .. } => Some((to, sent, table)),
                            _ => None,
                        }),
                )
            }
            _ => None,
        })
        .flatten()
        .collect()
}

fn rtt_replies(out: &[Action]) -> Vec<(NodeId, u64)> {
    out.iter()
        .filter_map(|a| match a {
            Action::Send(o) => {
                let to = o.to;
                Some(
                    crate::codec::Packet::decode(&o.frame.to_bytes(), &r_wire())
                        .ok()?
                        .bodies
                        .into_iter()
                        .filter_map(move |b| match b {
                            Body::RttReply { sent, .. } => Some((to, sent)),
                            _ => None,
                        }),
                )
            }
            _ => None,
        })
        .flatten()
        .collect()
}

/// Delivers `from`'s answer to a probe `r` sent it at `sent`, arriving at `at`.
fn answer(r: &mut Replica, from: u32, sent: u64, at: u64) {
    if let Some(p) = &mut r.placement {
        p.seed_awaiting(NodeId(from), [sent]);
    }
    r.handle(Timestamp(at), from_peer(from, r.me.0, Body::RttReply { incarnation: r.incarnation, sent }))
        .unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
}

/// Applies one decided slot holding an application entry from each of `origins`.
fn apply_writes(r: &mut Replica, at: Timestamp, origins: &[u32]) {
    let items: Vec<Item> = origins
        .iter()
        .enumerate()
        .map(|(i, &o)| Item {
            entry: Entry {
                origin: NodeId(o),
                incarnation: 1,
                id: ProposalId(r.commit_index() * 16 + i as u64),
                payload: Bytes::from_static(b"w"),
            },
            kind: Kind::App,
        })
        .collect();
    apply_items(r, at, &items);
}

/// Applies one decided slot holding `items`.
fn apply_items(r: &mut Replica, at: Timestamp, items: &[Item]) {
    let decided = Proposal {
        priority: 1,
        key: ValueKey { origin: NodeId(1), incarnation: 1, seq: r.commit_index() },
        value: batch::encode(items),
    };
    let slot = Slot(r.commit_index());
    announce(r, at, 1, slot, decided);
}

#[test]
fn a_write_starts_probing_every_other_member() {
    let mut r = placed(0);
    assert_eq!(r.next_deadline(), None);
    apply_writes(&mut r, Timestamp(10 * MS), &[1]);
    let at = r.next_deadline().expect("a probe is due");
    r.handle_timeout(at).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    let sent: Vec<_> = probes(&out).into_iter().map(|(to, sent, _)| (to, sent)).collect();
    assert_eq!(sent, [(NodeId(1), at.0), (NodeId(2), at.0)]);
    assert_eq!(r.placement.as_ref().unwrap().next_probe_at(), Some(at.after(PROBE_INTERVAL)));
}

#[test]
fn round_trips_converge_and_an_outlier_moves_the_average_by_an_eighth() {
    let mut p = new_placement(0);
    let mut t = 0;
    for _ in 0..4 {
        t += PROBE_INTERVAL;
        unit_answer(&mut p, 1, t, t + 80 * MS);
    }
    assert_eq!(p.fresh_rtt(Timestamp(t + 80 * MS), NodeId(1)), Some(80 * MS));
    t += PROBE_INTERVAL;
    unit_answer(&mut p, 1, t, t + 880 * MS);
    assert_eq!(p.fresh_rtt(Timestamp(t + 880 * MS), NodeId(1)), Some(80 * MS - 10 * MS + 110 * MS));
    // A reply claiming a send time in the future is ignored.
    unit_answer(&mut p, 1, t + 900 * MS, t + 881 * MS);
    assert_eq!(p.fresh_rtt(Timestamp(t + 881 * MS), NodeId(1)), Some(180 * MS));
}

#[test]
fn a_round_trip_not_sampled_for_a_while_is_unknown() {
    let mut p = new_placement(0);
    unit_answer(&mut p, 1, MS, 5 * MS);
    assert_eq!(p.fresh_rtt(Timestamp(5 * MS), NodeId(1)), Some(4 * MS));
    let later = 5 * MS + 5 * PROBE_INTERVAL;
    assert_eq!(p.fresh_rtt(Timestamp(later), NodeId(1)), None);
    // The next sample starts a new average rather than blending into the stale one.
    unit_answer(&mut p, 1, later, later + 200 * MS);
    assert_eq!(p.fresh_rtt(Timestamp(later + 200 * MS), NodeId(1)), Some(200 * MS));
}

#[test]
fn only_the_reply_to_the_latest_probe_counts() {
    let mut p = new_placement(0);
    // Unsolicited: no probe went to member 1.
    p.on_rtt_reply(Timestamp(5 * MS), 1, NodeId(1), 1, MS);
    assert_eq!(p.fresh_rtt(Timestamp(5 * MS), NodeId(1)), None);
    unit_answer(&mut p, 1, 10 * MS, 12 * MS);
    assert_eq!(p.fresh_rtt(Timestamp(12 * MS), NodeId(1)), Some(2 * MS));
    // A duplicate of the same reply, arriving much later, is not sampled again.
    p.on_rtt_reply(Timestamp(900 * MS), 1, NodeId(1), 1, 10 * MS);
    assert_eq!(p.fresh_rtt(Timestamp(900 * MS), NodeId(1)), Some(2 * MS));
    // Nor is a reply to a probe older than one already answered.
    p.seed_awaiting(NodeId(1), [920 * MS, 930 * MS]);
    unit_answer(&mut p, 1, 940 * MS, 941 * MS);
    p.on_rtt_reply(Timestamp(950 * MS), 1, NodeId(1), 1, 920 * MS);
    assert_eq!(p.awaiting(NodeId(1)), [] as [u64; 0]);
    assert_eq!(p.fresh_rtt(Timestamp(950 * MS), NodeId(1)), Some(2 * MS - MS / 4 + MS / 8));
}

#[test]
fn a_round_trip_longer_than_the_probe_interval_is_measured() {
    let mut p = new_placement(0);
    p.record_writes(Timestamp(MS), &app_writes(&[1]));
    // Probes go out every second; member 1 answers the first one 1.5 s later.
    let first = p.next_probe_at().unwrap();
    tick_at(&mut p, first.0);
    tick_at(&mut p, first.after(PROBE_INTERVAL).0);
    let late = first.after(PROBE_INTERVAL + PROBE_INTERVAL / 2);
    p.on_rtt_reply(late, 1, NodeId(1), 1, first.0);
    assert_eq!(p.fresh_rtt(late, NodeId(1)), Some(PROBE_INTERVAL + PROBE_INTERVAL / 2));
}

#[test]
fn a_probe_is_answered_and_its_table_kept() {
    let mut r = placed(0);
    let mut out = Vec::new();
    let table = alloc::vec![(NodeId(0), 70 * MS), (NodeId(2), 30 * MS), (NodeId(9), MS)];
    r.handle(
        Timestamp(3 * MS),
        from_peer(1, 0, Body::RttProbe { incarnation: 7, sent: 12345, commit: 0, table }),
    )
    .unwrap();
    r.poll_actions(&mut out);
    assert_eq!(rtt_replies(&out), [(NodeId(1), 12345)]);
    let kept = r.placement.as_ref().unwrap().table(NodeId(1)).unwrap();
    assert_eq!(kept.0, [(NodeId(0), 70 * MS), (NodeId(2), 30 * MS)], "only members in force");
    assert_eq!(kept.1, Timestamp(3 * MS));
}

#[test]
fn the_probe_carries_this_members_fresh_round_trips() {
    let mut p = new_placement(0);
    unit_answer(&mut p, 2, MS, 5 * MS);
    p.record_writes(Timestamp(6 * MS), &app_writes(&[0]));
    let at = p.next_probe_at().unwrap();
    let sent = tick_at(&mut p, at.0);
    let tables: Vec<_> = sent
        .into_iter()
        .filter_map(|(_, b)| match b {
            Body::RttProbe { table, .. } => Some(table),
            _ => None,
        })
        .collect();
    assert_eq!(tables, [alloc::vec![(NodeId(2), 4 * MS)], alloc::vec![(NodeId(2), 4 * MS)]]);
}

#[test]
fn an_idle_cluster_stops_probing_and_goes_quiet() {
    let mut p = new_placement(0);
    p.record_writes(Timestamp(MS), &app_writes(&[2]));
    let mut probed = 0;
    while let Some(at) = p.next_probe_at() {
        assert!(at.0 <= MS + ACTIVE_FOR + 2 * PROBE_INTERVAL, "still probing at {at:?}");
        probed += tick_at(&mut p, at.0).len();
    }
    assert!(probed > 0);
    // A new write starts it again.
    p.record_writes(Timestamp(MS + 60 * PROBE_INTERVAL), &app_writes(&[2]));
    assert!(p.next_probe_at().is_some());
}

#[test]
fn a_member_without_placement_neither_probes_nor_answers() {
    let mut r = replica_as(0);
    let mut out = Vec::new();
    apply_writes(&mut r, Timestamp(MS), &[1]);
    assert_eq!(r.next_deadline(), None);
    assert!(r.placement.is_none(), "no placement state allocated when disabled");
    r.handle(
        Timestamp(2 * MS),
        from_peer(1, 0, Body::RttProbe { incarnation: 7, sent: 7, commit: 0, table: Vec::new() }),
    )
    .unwrap();
    r.poll_actions(&mut out);
    assert!(rtt_replies(&out).is_empty());
    assert!(r.placement.is_none());
    answer(&mut r, 1, MS, 3 * MS);
    assert_eq!(r.members()[1].round_trip, None);
}

#[test]
fn writes_are_counted_by_origin_and_reads_are_not() {
    let mut r = placed(0);
    apply_writes(&mut r, Timestamp(MS), &[1, 1, 2]);
    apply_writes(&mut r, Timestamp(2 * MS), &[2, 0]);
    let mut out = Vec::new();
    r.read_barrier(Timestamp(3 * MS)).unwrap();
    r.poll_actions(&mut out);
    assert_eq!(r.placement.as_ref().unwrap().write_counts(), [(0, 1), (1, 2), (2, 2)]);
}

#[test]
fn a_restarted_replica_measures_afresh() {
    let mut cfg = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [9; 32]);
    cfg.placement = Some(PlacementConfig::default());
    let r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    assert!(!r.placement.as_ref().unwrap().has_state());
    assert_eq!(r.placement.as_ref().unwrap().next_probe_at(), None);
}

#[test]
fn probing_lasts_four_rounds_past_the_last_write_and_remembers_four_probes() {
    let mut p = new_placement(0);
    p.record_writes(Timestamp(MS), &app_writes(&[1]));
    let mut rounds = Vec::new();
    while let Some(at) = p.next_probe_at() {
        let sent = tick_at(&mut p, at.0);
        rounds.extend(sent.into_iter().next().and_then(|(_, b)| match b {
            Body::RttProbe { sent, .. } => Some(sent),
            _ => None,
        }));
    }
    // Spelled out rather than from the constants, so a change to them shows.
    let expected: Vec<u64> = (0..5).map(|i| MS + i * PROBE_INTERVAL).collect();
    assert_eq!(rounds, expected, "the last write at 1 ms, then four seconds active");
    assert_eq!(p.awaiting(NodeId(1)), &expected[1..], "unanswered: the four latest");
}

#[test]
fn a_reply_within_the_tick_of_its_probe_measures_zero() {
    let mut p = new_placement(0);
    unit_answer(&mut p, 1, 5 * MS, 5 * MS);
    assert_eq!(p.fresh_rtt(Timestamp(5 * MS), NodeId(1)), Some(0));
}

#[test]
fn a_reply_to_another_incarnations_probe_is_ignored() {
    let mut p = new_placement(0);
    // Same send time, but echoed for a previous incarnation (its clock started over).
    p.seed_awaiting(NodeId(1), [MS]);
    p.on_rtt_reply(Timestamp(5 * MS), 2, NodeId(1), 1, MS);
    assert_eq!(p.fresh_rtt(Timestamp(5 * MS), NodeId(1)), None);
    assert_eq!(p.awaiting(NodeId(1)), [MS], "the probe still awaits its own reply");
}

/// One probe round at `t` after `latencies` own commits (ns); the tail it reports.
fn round_with(p: &mut Placement, t: u64, latencies: &[u64]) -> Option<u64> {
    for &ns in latencies {
        p.record_commit_latency(ns);
    }
    p.force_active(Timestamp(t));
    tick_at(p, t);
    p.tail()
}

#[test]
fn a_round_without_own_commits_reports_no_tail() {
    let mut p = new_placement(0);
    assert_eq!(round_with(&mut p, PROBE_INTERVAL, &[2 * MS; 10]), Some(2 * MS));
    assert_eq!(round_with(&mut p, 2 * PROBE_INTERVAL, &[]), None, "an older tail is not fresh");
}

#[test]
fn the_tail_spans_the_whole_round_however_many_commits() {
    // 1,024 fast commits, then 2,000 slow ones: most of the round was slow.
    let mut p = new_placement(0);
    let mut l = alloc::vec![MS; 1024];
    l.extend(core::iter::repeat_n(10 * MS, 2000));
    assert_eq!(round_with(&mut p, PROBE_INTERVAL, &l), Some(10 * MS));
    assert_eq!(p.latency_state(), (&[][..], 1), "the next round starts over");
}

#[test]
fn a_probe_without_a_tail_drops_the_one_reported_before() {
    let mut p = new_placement(0);
    p.on_rtt_probe(
        Timestamp(3 * MS),
        NodeId(1),
        RttProbeInput { incarnation: 7, sent: 1, commit: 5 * MS, table: Vec::new() },
        &MEMBERS,
    );
    assert_eq!(p.observed(NodeId(1)), Some((5 * MS, Timestamp(3 * MS))));
    p.on_rtt_probe(
        Timestamp(4 * MS),
        NodeId(1),
        RttProbeInput { incarnation: 7, sent: 1, commit: 0, table: Vec::new() },
        &MEMBERS,
    );
    assert_eq!(p.observed(NodeId(1)), None, "a round without own commits reports none");
}

#[test]
fn the_tail_is_the_ninetieth_percentile() {
    let mut p = new_placement(0);
    let l: Vec<u64> = (1..=10).rev().map(|k| k * MS).collect();
    assert_eq!(round_with(&mut p, PROBE_INTERVAL, &l), Some(9 * MS));
}

#[test]
fn past_the_cap_every_other_sample_goes_and_the_stride_doubles() {
    // Latency k ns for the k-th commit from 0, so a sample names its commit.
    let mut p = new_placement(0);
    for k in 0..1024 {
        p.record_commit_latency(k);
    }
    let evens: Vec<u64> = (0..1024).step_by(2).collect();
    assert_eq!(p.latency_state(), (&evens[..], 2));
    p.record_commit_latency(1024);
    p.record_commit_latency(1025);
    assert_eq!(p.latency_state().0[512..], [1024], "one in two from then on, starting at once");
    for k in 1026..=2048 {
        p.record_commit_latency(k);
    }
    assert_eq!(p.latency_state().1, 4);
    assert_eq!(p.latency_state().0.last(), Some(&2048), "one in four, starting at once");
}

#[test]
fn only_own_application_entries_feed_the_tail() {
    let mut r = placed(0);
    let own = |id: u64, kind: Kind| Item {
        entry: Entry {
            origin: NodeId(0),
            incarnation: r.incarnation,
            id: ProposalId(id),
            payload: Bytes::new(),
        },
        kind,
    };
    let items = [own(1, Kind::App), own(2, Kind::Reconfigure)];
    r.entries.insert_own(ProposalId(1), Timestamp(MS), Kind::App);
    r.entries.insert_own(ProposalId(2), Timestamp(2 * MS), Kind::Reconfigure);
    apply_items(&mut r, Timestamp(10 * MS), &items);
    assert_eq!(
        r.placement.as_ref().unwrap().latency_state().0,
        [9 * MS],
        "an order change's latency counted"
    );
}

#[test]
fn a_tenure_starts_when_the_replica_starts_not_at_the_clocks_epoch() {
    let mut cfg = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [9; 32]);
    cfg.placement = Some(PlacementConfig::default());
    let start = Timestamp(1_000 * PROBE_INTERVAL);
    let r = Replica::bootstrap(cfg, start).unwrap();
    assert_eq!(r.placement.as_ref().unwrap().tenure().since(), start);
}

#[test]
fn note_peer_rtt_seeds_quorum_rtt_and_probe_peer_rtt_false_skips_probes() {
    let members = alloc::vec![NodeId(0), NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
    let mut cfg = Config::new([3; 16], NodeId(0), members, [9; 32]);
    cfg.placement = Some(PlacementConfig { rtt_source: RttSource::Injected, ..PlacementConfig::default() });
    let mut r = Replica::bootstrap(cfg, Timestamp(10 * MS)).unwrap();
    assert!(!r.is_idle(), "pending initial Persist");
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    r.handle(Timestamp(10 * MS), Input::Persisted(PersistId(0))).unwrap();
    r.poll_actions(&mut out);
    assert!(r.is_idle() && r.next_deadline().is_none());

    // Fast peer injected before slow majority peers still converges to quorum median (80ms).
    r.note_peer_rtt(Timestamp(20 * MS), NodeId(0), 1);
    r.note_peer_rtt(Timestamp(20 * MS), NodeId(1), MS);
    r.note_peer_rtt(Timestamp(20 * MS), NodeId(2), 80 * MS);
    r.note_peer_rtt(Timestamp(20 * MS), NodeId(3), 100 * MS);
    r.note_peer_rtt(Timestamp(20 * MS), NodeId(4), 120 * MS);
    r.note_peer_rtt(Timestamp(15 * MS), NodeId(2), 2 * MS); // stale timestamp ignored
    assert_eq!(r.pacing.request_rtt(), Some(80 * MS));
    assert!(r.pacing.is_rtt_seeded());
    assert_eq!(r.members()[2].round_trip, Some(80 * MS));

    r.note_request_rtt(20 * MS, false);
    assert!(!r.pacing.is_rtt_seeded());

    apply_writes(&mut r, Timestamp(30 * MS), &[1]);
    assert!(!r.is_idle(), "pending Persist from decided slot");
    r.handle(Timestamp(30 * MS), Input::Persisted(PersistId(1))).unwrap();
    r.poll_actions(&mut out);
    out.clear();
    let at = r.next_deadline().expect("placement timer active");
    assert!(!r.is_idle(), "active placement probe timer");
    r.handle_timeout(at).unwrap();
    r.poll_actions(&mut out);
    assert!(probes(&out).is_empty(), "probe_peer_rtt=false must emit no RttProbe");
    r.handle_timeout(Timestamp(30 * MS + ACTIVE_FOR + PROBE_INTERVAL)).unwrap();
    r.poll_actions(&mut out);
    assert!(r.is_idle() && r.next_deadline().is_none());
}
