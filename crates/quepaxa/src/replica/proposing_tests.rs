//! Proposer side: reply counters, the leader's forward cap, split forwards, and a lost
//! slot's entries.

use alloc::vec::Vec;

use bytes::Bytes;

use super::tests::{announce, from_peer, proposal, replica_as};
use super::watch_tests::forwards_to;
use super::*;
use crate::api::{Action, Config};
use crate::batch::{self, Entry, Item, Kind, Piece};
use crate::codec::{Body, reply_proposal};
use crate::proposal::{LEADER_PRIORITY, Proposal};
use crate::types::{NodeId, ProposalId, Slot, Timestamp};

fn item(origin: u32, id: u64, payload: Bytes) -> Item {
    Item {
        entry: Entry { origin: NodeId(origin), incarnation: 1, id: ProposalId(id), payload },
        kind: Kind::App,
    }
}

/// Leader 0 driving the slot of one local entry, with the proposal it asks recorder 1 for.
fn leading() -> (Replica, Slot, Proposal) {
    let mut r = replica_as(0);
    let mut out = Vec::new();
    r.propose(Timestamp(1), Bytes::from_static(b"x")).unwrap();
    r.poll_actions(&mut out);
    let (&slot, a) = r.proposers.iter().next().expect("the leader drives a slot");
    let request = a.prop.request_for(NodeId(1)).cloned().expect("recorder 1 is asked");
    (r, slot, request)
}

#[test]
fn a_reply_whose_value_does_not_resolve_is_rejected() {
    let (mut r, slot, _) = leading();
    let step = r.proposers[&slot].prop.step();
    // A value sent by reference to a key the request did not carry.
    let foreign = proposal(1, 2, 0);
    let first = Some(reply_proposal(&foreign, foreign.key));
    r.handle(r.now, from_peer(1, 0, Body::RecordReply { slot, req_step: step, step, first, prev_agg: None }))
        .unwrap();
    assert_eq!(r.metrics().messages_rejected, 1);
}

#[test]
fn the_leaders_value_decided_after_the_first_step_is_not_a_fast_path_decision() {
    let (mut r, slot, own) = leading();
    let mut out = Vec::new();
    assert_eq!(own.priority, LEADER_PRIORITY);
    let wire = || Some(reply_proposal(&own, own.key));
    // Recorder 1 is already at step 6 with the leader's value first: the proposer adopts it.
    r.handle(
        r.now,
        from_peer(1, 0, Body::RecordReply { slot, req_step: 4, step: 6, first: wire(), prev_agg: None }),
    )
    .unwrap();
    r.poll_actions(&mut out);
    assert_eq!(r.proposers[&slot].prop.step(), 6);
    // Both remote recorders report it as the aggregate of step 5: decided at step 6.
    for from in [1, 2] {
        let reply = Body::RecordReply { slot, req_step: 6, step: 6, first: wire(), prev_agg: wire() };
        r.handle(r.now, from_peer(from, 0, reply)).unwrap();
        r.poll_actions(&mut out);
    }
    assert!(r.log_state.decision_proposal(slot).is_some_and(|p| p.key == own.key), "decided at step 6");
    assert_eq!(r.metrics().fast_path_decisions, 0);
}

#[test]
fn the_leader_takes_forwards_up_to_its_cap_and_no_more() {
    // cap = max_outstanding_proposals · members = 2 · 3.
    let accepted = |n: u64| {
        let mut r = replica_as(0);
        let mut out = Vec::new();
        r.cfg.as_config_mut().max_outstanding_proposals = 2;
        let entries: Vec<Item> = (1..=n).map(|id| item(1, id, Bytes::from_static(b"x"))).collect();
        r.handle(Timestamp(1), from_peer(1, 0, Body::Forward { seq: 0, batch: batch::encode(&entries) }))
            .unwrap();
        r.poll_actions(&mut out);
        r.entries.pending().len() + r.entries.batches().values().map(|b| b.entries.len()).sum::<usize>()
    };
    assert_eq!(accepted(6), 6, "a forward that fills the cap exactly is taken");
    assert_eq!(accepted(7), 0, "one past the cap is refused whole");
}

#[test]
fn a_forward_split_across_batches_counts_each_one() {
    let mut r = replica_as(1);
    let mut out = Vec::new();
    r.cfg.as_config_mut().max_batch_bytes = 128;
    for id in 1..=2 {
        r.entries.submit(Timestamp(0), item(1, id, Bytes::from(alloc::vec![0; 80])));
    }
    r.drive();
    r.poll_actions(&mut out);
    assert_eq!(forwards_to(&out, 0), 2);
    assert_eq!(r.metrics().forwarded, 2);
}

#[test]
fn a_leader_decision_at_the_instant_a_batch_starts_is_not_progress_since() {
    // As `entries_a_leader_handed_over_go_back_to_it_once_it_decides_again`, but the leader's
    // own decision arrives at the instant the batch was proposed: not after it, so the entry
    // is proposed here again rather than handed back.
    let mut r = replica_as(1);
    let mut out = Vec::new();
    let entries = [item(2, 7, Bytes::from_static(b"x"))];
    r.handle(Timestamp(1), from_peer(0, 1, Body::Forward { seq: 0, batch: batch::encode(&entries) }))
        .unwrap();
    r.poll_actions(&mut out);
    let slot = r.entries.batches().values().find_map(|b| b.slot).expect("the entry is proposed here");
    let own = Body::decided(Slot(slot.0 + 1), proposal(1, 0, 1));
    r.handle(Timestamp(1), from_peer(0, 1, own)).unwrap();
    r.poll_actions(&mut out);
    assert_eq!(r.watch.last_progressed(), Some(Timestamp(1)));
    out.clear();
    r.handle(
        Timestamp(3),
        from_peer(
            0,
            1,
            Body::Entries { first: slot, proposals: alloc::vec![proposal(1, 0, 0)], content: Vec::new() },
        ),
    )
    .unwrap();
    r.poll_actions(&mut out);
    assert_eq!(forwards_to(&out, 0), 0, "not handed back to the leader");
    assert!(
        r.entries
            .batches()
            .values()
            .any(|b| b.slot.is_some() && b.entries.iter().any(|e| e.2 == ProposalId(7))),
        "proposed again in a slot of this replica's own"
    );
}

const MS: u64 = 1_000_000;

/// Leader 0 proposing replica 2's entry in slot 0 and its own in slot 1, steps aside once a
/// write has waited 4δ on its stuck disk while the others decide: both batches keep their
/// slots, and their entries go to replica 1 too. Returns the replica, its own entry, and
/// when it stepped aside. `check_entries` holds after every call.
fn aside_with_slots_in_flight() -> (Replica, ProposalId, Timestamp) {
    let mut r = replica_as(0);
    let mut out = Vec::new();
    r.pacing.set_commit_latency_for_test(5 * MS);
    r.watch.assume_usual_disk(MS);
    let theirs = [item(2, 7, Bytes::from_static(b"theirs"))];
    r.handle(Timestamp(MS), from_peer(2, 0, Body::Forward { seq: 0, batch: batch::encode(&theirs) }))
        .unwrap();
    r.poll_actions(&mut out);
    r.check_entries().unwrap();
    let own = r.propose(Timestamp(MS), Bytes::from_static(b"own")).unwrap();
    r.poll_actions(&mut out);
    r.check_entries().unwrap();
    let slots: Vec<_> = r.entries.batches().values().filter_map(|b| b.slot).collect();
    assert_eq!(slots, [Slot(0), Slot(1)], "each in a slot of its own");
    let elsewhere = Body::decided(Slot(9), proposal(1, 1, 9));
    r.handle(Timestamp(10 * MS), from_peer(1, 0, elsewhere)).unwrap();
    r.poll_actions(&mut out);
    let aside = Timestamp(MS + 80 * MS);
    r.handle_timeout(aside).unwrap();
    r.poll_actions(&mut out);
    r.check_entries().unwrap();
    assert_eq!(r.target(), NodeId(1), "stepped aside");
    assert_eq!(r.entries.forwarded().get(&own).map(|(_, at)| *at), Some(aside), "its own entry handed on");
    assert_eq!(r.entries.batches().values().filter(|b| b.slot.is_some()).count(), 2, "both slots kept");
    (r, own, aside)
}

/// Replica 1 decides `slot` with a value of its own.
fn lose(r: &mut Replica, slot: u64, at: Timestamp) {
    announce(r, at, 1, Slot(slot), proposal(1, 1, slot));
    r.check_entries().unwrap();
}

#[test]
fn entries_stay_tracked_when_a_stepped_aside_leader_loses_its_slots() {
    let (mut r, own, aside) = aside_with_slots_in_flight();
    lose(&mut r, 0, aside.after(5 * MS));
    lose(&mut r, 1, aside.after(5 * MS));
    assert!(r.entries.own().contains_key(&own));
}

/// #187 D2. Stepped aside, the leader already handed its slotted batches' entries on. When
/// it then loses those slots, replica 2's entry is not proposed here, on the stuck disk with
/// the whole window open: it went to replica 1 at stepping aside. Its own entry is handed on
/// once more, since replica 1 decided the slot without it, and then waits in that one place.
#[test]
fn a_stepped_aside_leader_losing_its_slots_proposes_nothing_and_hands_its_own_on_once() {
    let (mut r, own, aside) = aside_with_slots_in_flight();
    lose(&mut r, 0, aside.after(5 * MS));
    assert!(r.proposers.keys().all(|s| *s == Slot(1)), "nothing proposed here while stepped aside");
    let mut out = Vec::new();
    let at = aside.after(5 * MS);
    out.extend(announce(&mut r, at, 1, Slot(1), proposal(1, 1, 1)));
    r.check_entries().unwrap();
    assert!(r.proposers.is_empty(), "nothing proposed here while stepped aside");
    assert_eq!(forwards_to(&out, 1), 1, "its own entry handed on once more");
    assert_eq!(
        r.entries.forwarded().get(&own).map(|(_, t)| *t),
        Some(at),
        "handed on when the slot was lost"
    );
    assert!(
        !r.entries.pending().iter().any(|p| matches!(p, Piece::Entry(i) if i.entry.id == own)),
        "not also pending"
    );
    assert!(
        !r.entries.relayed().iter().any(|p| matches!(p, Piece::Entry(i) if i.entry.id == own)),
        "not also relayed"
    );
    assert!(r.entries.batches().values().all(|b| !b.entries.iter().any(|e| e.2 == own)), "in no batch");
}

/// Recorders 1 and 2 answer `slot`'s first step at `at` with `own` first: decided there.
fn decide_at_the_first_step(r: &mut Replica, at: Timestamp, slot: Slot, own: &Proposal) {
    let mut out = Vec::new();
    for from in [1, 2] {
        let first = Some(reply_proposal(own, own.key));
        let reply = Body::RecordReply { slot, req_step: 4, step: 4, first, prev_agg: None };
        r.handle(at, from_peer(from, 0, reply)).unwrap();
        r.poll_actions(&mut out);
    }
    assert!(r.log_state.contains_decided(slot), "decided at the first step");
}

/// Waits from each retransmission of `slot`'s current step to the next, in ms.
fn resend_gaps(r: &mut Replica, slot: Slot, n: usize) -> Vec<u64> {
    let mut out = Vec::new();
    let mut at = r.proposers[&slot].resend_at().unwrap();
    (0..n)
        .map(|_| {
            r.handle_timeout(at).unwrap();
            r.poll_actions(&mut out);
            let next = r.proposers[&slot].resend_at().unwrap();
            let gap = (next.0 - at.0) / MS;
            at = next;
            gap
        })
        .collect()
}

#[test]
fn resends_of_a_step_back_off_up_to_hedge_max() {
    let (mut r, slot, own) = leading();
    assert_eq!(r.proposers[&slot].resend_at(), Some(Timestamp(1).after(50 * MS)), "retransmit_interval");
    // A request queued behind a saturated link is not lost: each resend waits twice as long.
    assert_eq!(resend_gaps(&mut r, slot, 6), [100, 200, 400, 800, 1000, 1000], "doubling to hedge_max");
    assert_eq!(r.metrics().retransmits, 6);
    // Recorder 1 is at step 6 already: the new step starts from the floor again.
    let first = Some(reply_proposal(&own, own.key));
    let now = r.now;
    let reply = Body::RecordReply { slot, req_step: 4, step: 6, first, prev_agg: None };
    r.handle(now, from_peer(1, 0, reply)).unwrap();
    r.poll_actions(&mut Vec::new());
    assert_eq!(r.proposers[&slot].prop.step(), 6);
    assert_eq!(r.proposers[&slot].resend_at(), Some(now.after(50 * MS)), "a new step is not backed off");
    assert_eq!(resend_gaps(&mut r, slot, 2), [100, 200]);
}

#[test]
fn resends_wait_at_least_twice_the_first_step_round_trip() {
    let (mut r, slot, own) = leading();
    // Decided at the first step 40 ms after it started, never resent.
    let at = Timestamp(1 + 40 * MS);
    decide_at_the_first_step(&mut r, at, slot, &own);
    assert_eq!(r.pacing.request_rtt(), Some(40 * MS));
    r.propose(at, Bytes::from_static(b"y")).unwrap();
    r.poll_actions(&mut Vec::new());
    let (&next, a) = r.proposers.iter().next().expect("the next slot is driven");
    assert_eq!(a.resend_at(), Some(at.after(80 * MS)), "2 × 40 ms, above retransmit_interval");
    assert_eq!(resend_gaps(&mut r, next, 2), [160, 320]);
    // A faster slot pulls the round trip down slowly; a slower one raises it at once.
    let (mut r, slot, own) = leading();
    r.pacing.set_request_rtt_for_test(80 * MS);
    decide_at_the_first_step(&mut r, Timestamp(1 + 40 * MS), slot, &own);
    assert_eq!(r.pacing.request_rtt(), Some(80 * MS - 10 * MS + 5 * MS));
    let (mut r, slot, own) = leading();
    r.pacing.set_request_rtt_for_test(10 * MS);
    decide_at_the_first_step(&mut r, Timestamp(1 + 40 * MS), slot, &own);
    assert_eq!(r.pacing.request_rtt(), Some(40 * MS));
}

#[test]
fn a_slot_resent_before_its_decision_teaches_no_round_trip() {
    let (mut r, slot, own) = leading();
    assert_eq!(resend_gaps(&mut r, slot, 1), [100]);
    let at = r.now.after(MS);
    decide_at_the_first_step(&mut r, at, slot, &own);
    assert_eq!(r.pacing.request_rtt(), None, "the answer may be to either copy of the request");
}

#[test]
fn a_slow_resent_slot_still_raises_the_round_trip() {
    let (mut r, slot, own) = leading();
    r.pacing.set_request_rtt_for_test(10 * MS);
    assert_eq!(resend_gaps(&mut r, slot, 1), [100]);
    // Decides 60 ms after the resend: whether it answered the first or second copy, the
    // true round trip is at least 60 ms, so the floor rises instead of resending every slot.
    let at = r.now.after(60 * MS);
    decide_at_the_first_step(&mut r, at, slot, &own);
    assert_eq!(r.pacing.request_rtt(), Some(60 * MS));
    assert_eq!(r.resend_wait(None), 120 * MS);
    // A fast answer right after a resend never pulls the round trip down.
    let (mut r, slot, own) = leading();
    r.pacing.set_request_rtt_for_test(60 * MS);
    assert_eq!(resend_gaps(&mut r, slot, 1), [240]);
    let at = r.now.after(5 * MS);
    decide_at_the_first_step(&mut r, at, slot, &own);
    assert_eq!(r.pacing.request_rtt(), Some(60 * MS));
}

#[test]
fn pin_mismatch_releases_local_batch_and_keeps_e6() {
    let (mut r, slot, own) = leading();
    let id = crate::batch::DataId { origin: NodeId(1), incarnation: 1, seq: 9 };
    let stored = Bytes::from_static(b"held-bytes");
    r.custody.insert_test_batch(id, stored.clone());
    let mismatch = crate::batch::Ref { id, len: stored.len() as u32, crc: crate::crc::crc32c(&stored) ^ 1 };
    let bad = Proposal {
        priority: 0,
        key: crate::proposal::ValueKey { origin: NodeId(1), incarnation: 1, seq: 9 },
        value: crate::batch::encode_pieces(&[crate::batch::Piece::Ref(mismatch)]),
    };
    // Adopt `bad` referencing mismatched content while `r` holds an active LocalBatch in `slot`.
    r.handle(
        r.now,
        from_peer(
            1,
            0,
            Body::RecordReply {
                slot,
                req_step: 4,
                step: 6,
                first: Some(reply_proposal(&bad, own.key)),
                prev_agg: None,
            },
        ),
    )
    .unwrap();
    r.poll_actions(&mut Vec::new());
    assert!(!r.proposers.contains_key(&slot), "mismatched proposer must be removed");
    assert_eq!(r.check_entries(), Ok(()), "entries invariant E6 must remain intact");
}

#[test]
fn joiner_does_not_drive_pre_handover_slots_of_prior_epoch() {
    use super::tla_traces::{next_seed, sim_config};
    use crate::api::Input;
    let t0 = Timestamp(0);
    let members = |xs: &[u32]| xs.iter().copied().map(NodeId).collect::<Vec<_>>();
    let mut rs: Vec<Replica> = (0..4)
        .map(|i| Replica::bootstrap(sim_config(i, &[0, 1, 2], next_seed(900 + u64::from(i))), t0).unwrap())
        .collect();
    let mut q = alloc::collections::VecDeque::new();
    let drain_one = |i: usize, r: &mut Replica, q: &mut alloc::collections::VecDeque<(usize, Input)>| {
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        for a in out {
            match a {
                Action::Send(o) => q.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes()))),
                Action::Persist { id, then, .. } => {
                    q.extend(
                        then.into_iter().map(|o| (o.to.0 as usize, Input::Message(o.frame.into_bytes()))),
                    );
                    q.push_back((i, Input::Persisted(id)));
                }
                _ => {}
            }
        }
    };
    let mut step = |rs: &mut [Replica]| loop {
        for (i, r) in rs.iter_mut().enumerate() {
            drain_one(i, r, &mut q);
        }
        let Some((to, input)) = q.pop_front() else { break };
        rs[to].handle(t0, input).unwrap();
    };
    step(&mut rs);
    rs[0].propose_reconfiguration(t0, members(&[0, 1, 2, 3]), members(&[0, 1, 2, 3])).unwrap();
    step(&mut rs);
    assert_eq!(rs[3].log_state.schedule().epoch(), (1, crate::schedule::LAG));
    assert!(
        rs[3].seen.is_empty(),
        "joiner 3 must not mark pre-handover epoch-0 slots as seen: {:?}",
        rs[3].seen
    );
}

#[test]
fn removed_replica_reforwards_entries_instead_of_stranding_in_relayed() {
    use super::tla_traces::{next_seed, sim_config};
    use crate::api::Input;
    let t0 = Timestamp(0);
    let members = |xs: &[u32]| xs.iter().copied().map(NodeId).collect::<Vec<_>>();
    let mut rs: Vec<Replica> = (0..3)
        .map(|i| Replica::bootstrap(sim_config(i, &[0, 1, 2], next_seed(910 + u64::from(i))), t0).unwrap())
        .collect();
    let mut q = alloc::collections::VecDeque::new();
    let mut deliver = |rs: &mut [Replica], now: Timestamp| loop {
        for (i, r) in rs.iter_mut().enumerate() {
            let mut out = Vec::new();
            r.poll_actions(&mut out);
            for a in out {
                match a {
                    Action::Send(o) => q.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes()))),
                    Action::Persist { id, then, .. } => {
                        q.extend(
                            then.into_iter().map(|o| (o.to.0 as usize, Input::Message(o.frame.into_bytes()))),
                        );
                        q.push_back((i, Input::Persisted(id)));
                    }
                    _ => {}
                }
            }
        }
        let Some((to, input)) = q.pop_front() else { break };
        rs[to].handle(now, input).unwrap();
    };
    deliver(&mut rs, t0);
    rs[1].propose_reconfiguration(t0, members(&[0, 1]), members(&[0, 1])).unwrap();
    deliver(&mut rs, t0);
    // Advance past LAG so [0, 1] is in force and node 2 is no longer a member of the active epoch.
    for slot in 1..crate::schedule::LAG {
        rs[0].propose(t0, Bytes::from(alloc::format!("fill-{slot}"))).unwrap();
        deliver(&mut rs, t0);
    }
    assert!(!rs[2].is_member(), "node 2 must be outside the active epoch");
    assert!(rs[2].outside());

    // Dropping node 0's forward until late triggers suspicion and rotates target to node 1.
    assert_eq!(rs[2].target(), NodeId(0));
    let id1 = rs[2].propose(t0, Bytes::from_static(b"rotate-on-late")).unwrap();
    let mut out = Vec::new();
    rs[2].poll_actions(&mut out);
    assert!(out.iter().any(|a| matches!(a, Action::Send(o) if o.to == NodeId(0))));
    let late_at = rs[2].next_deadline().expect("resend or late deadline armed");
    let t1 = Timestamp(late_at.0 + rs[2].cfg.hedge_max_ns() * 4 + 1);
    rs[2].handle_timeout(t1).unwrap();
    assert!(rs[2].watch.is_suspected(NodeId(0)), "late non-member forward must suspect dead target");
    assert_eq!(rs[2].target(), NodeId(1), "non-member must rotate to next member");
    assert!(!rs[2].entries.has_relayed(), "removed replica must not hold entries in relayed");
    assert!(rs[2].proposers.is_empty(), "removed replica must not propose in non-member slots");
    deliver(&mut rs, t1);
    assert!(rs[2].log_state.dedup().contains(NodeId(2), 1, id1));

    // Even if every member of the new epoch was suspected, a non-member still targets a member
    // rather than trying to propose directly.
    let after_coalesce = Timestamp(t1.0 + rs[2].cfg.hedge_max_ns() + 1);
    rs[2].watch.seed_suspect(NodeId(0), after_coalesce);
    rs[2].watch.seed_suspect(NodeId(1), after_coalesce);
    assert!(!rs[2].proposes_directly());
    assert!(members(&[0, 1]).contains(&rs[2].target()));

    let id2 = rs[2].propose(after_coalesce, Bytes::from_static(b"after-removal")).unwrap();
    out.clear();
    rs[2].poll_actions(&mut out);
    assert!(out.iter().any(|a| matches!(a, Action::Send(_))));
    let late_at = rs[2].next_deadline().expect("resend or late deadline armed");
    let t2 = Timestamp(late_at.0 + rs[2].cfg.hedge_max_ns() * 4 + 1);
    rs[2].handle_timeout(t2).unwrap();
    assert!(!rs[2].entries.has_relayed(), "removed replica must not hold entries in relayed");
    assert!(rs[2].proposers.is_empty(), "removed replica must not propose in non-member slots");

    deliver(&mut rs, t2);
    assert!(
        rs[2].log_state.dedup().contains(NodeId(2), 1, id2),
        "re-forwarded entry from removed replica must commit via current members"
    );
}

#[test]
fn route_drops_committed_and_resolved_own_entries() {
    use crate::dedup::Dedup;
    let mut entries = super::entries::Entries::new(NodeId(0), 1);
    let mut dedup = Dedup::default();

    let committed = item(0, 1, Bytes::from_static(b"committed"));
    entries.submit(Timestamp(10), committed.clone());
    assert!(dedup.first_time(NodeId(0), 1, ProposalId(1)));
    assert!(entries.resolved(ProposalId(1)).is_some());
    assert!(entries.received(alloc::vec![Piece::Entry(committed)], true, 16, Timestamp(12)));
    assert!(entries.route(false, Timestamp(12), &dedup).is_empty());
    assert!(entries.forwarded_item(ProposalId(1)).is_none());

    let resolved = item(0, 2, Bytes::from_static(b"resolved"));
    entries.submit(Timestamp(10), resolved.clone());
    assert!(entries.resolved(ProposalId(2)).is_some());
    assert!(entries.received(alloc::vec![Piece::Entry(resolved)], true, 16, Timestamp(15)));
    assert!(entries.route(false, Timestamp(15), &dedup).is_empty());
    assert!(entries.forwarded_item(ProposalId(2)).is_none());
}

#[test]
fn a_non_target_decision_after_target_progress_still_reproposes_foreign_entry() {
    let mut r = replica_as(1);
    let mut out = Vec::new();
    let entries = [item(2, 7, Bytes::from_static(b"x"))];
    r.handle(Timestamp(1), from_peer(0, 1, Body::Forward { seq: 0, batch: batch::encode(&entries) }))
        .unwrap();
    r.poll_actions(&mut out);
    let slot = r.entries.batches().values().find_map(|b| b.slot).expect("the entry is proposed here");
    r.handle(Timestamp(2), from_peer(0, 1, Body::decided(Slot(slot.0 + 1), proposal(1, 0, 1)))).unwrap();
    r.poll_actions(&mut out);
    assert_eq!(r.watch.last_progressed(), Some(Timestamp(2)));
    out.clear();
    r.handle(
        Timestamp(3),
        from_peer(
            2,
            1,
            Body::Entries { first: slot, proposals: alloc::vec![proposal(1, 2, 0)], content: Vec::new() },
        ),
    )
    .unwrap();
    r.poll_actions(&mut out);
    assert_eq!(forwards_to(&out, 0), 0, "non-target winner does not bounce foreign entry back to target");
    assert!(
        r.entries
            .batches()
            .values()
            .any(|b| b.slot.is_some() && b.entries.iter().any(|e| e.2 == ProposalId(7))),
        "foreign entry is proposed again locally"
    );
}

#[test]
fn outside_replica_with_own_entry_polls_catch_up_on_timeout() {
    use super::tla_traces::{next_seed, sim_config};
    use crate::api::Input;
    let mut cfg = sim_config(3, &[0, 1, 2], next_seed(920));
    cfg.follow_interval = None;
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    for a in out.drain(..) {
        if let Action::Persist { id, .. } = a {
            r.handle(Timestamp(0), Input::Persisted(id)).unwrap();
            r.poll_actions(&mut Vec::new());
        }
    }
    let mut t = Timestamp(1);
    let _id = r.propose(t, Bytes::from_static(b"wait")).unwrap();
    r.poll_actions(&mut out);
    out.clear();
    t = Timestamp(t.0 + r.cfg.retransmit_interval_ns() + 1);
    r.handle_timeout(t).unwrap();
    r.poll_actions(&mut out);
    let asked_catch_up = out.iter().any(|a| match a {
        Action::Send(o) => crate::codec::Packet::decode(&o.frame.to_bytes(), &r.wire)
            .is_ok_and(|p| p.bodies.iter().any(|b| matches!(b, Body::CatchUp { .. }))),
        _ => false,
    });
    assert!(asked_catch_up, "outside replica with an own pending entry must poll CatchUp on timeout");
}

#[test]
fn leaving_epoch_hands_relayed_entries_to_new_members() {
    use super::tla_traces::{next_seed, sim_config};
    use crate::api::Input;
    use crate::codec::{Envelope, Message};
    let t0 = Timestamp(0);
    let members = |xs: &[u32]| xs.iter().copied().map(NodeId).collect::<Vec<_>>();
    let cfgs: Vec<_> = (0..3).map(|i| sim_config(i, &[0, 1, 2], next_seed(930 + u64::from(i)))).collect();
    let mut rs: Vec<Replica> = cfgs.into_iter().map(|cfg| Replica::bootstrap(cfg, t0).unwrap()).collect();
    let mut q = alloc::collections::VecDeque::new();
    let mut step = |rs: &mut [Replica], skip_node2: bool| loop {
        for (i, r) in rs.iter_mut().enumerate().filter(|&(i, _)| !(skip_node2 && i == 2)) {
            let mut out = Vec::new();
            r.poll_actions(&mut out);
            for a in out {
                match a {
                    Action::Send(o) => q.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes()))),
                    Action::Persist { id, then, .. } => {
                        for o in then {
                            q.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes())));
                        }
                        q.push_back((i, Input::Persisted(id)));
                    }
                    _ => {}
                }
            }
        }
        let Some((to, input)) = q.pop_front() else { break };
        if !(skip_node2 && to == 2) {
            rs[to].handle(t0, input).unwrap();
        }
    };
    step(&mut rs, false);
    rs[1].propose_reconfiguration(t0, members(&[0, 1]), members(&[0, 1])).unwrap();
    step(&mut rs, true);
    for slot in 1..=crate::schedule::LAG {
        rs[0].propose(t0, Bytes::from(alloc::format!("fill-{slot}"))).unwrap();
        step(&mut rs, true);
    }
    assert!(rs[2].is_member(), "node 2 has not yet caught up past LAG");
    assert!(rs[2].entries.received(
        alloc::vec![Piece::Entry(item(1, 99, Bytes::from_static(b"relayed")))],
        false,
        16,
        t0
    ));
    assert!(rs[2].entries.has_relayed());

    // Deliver a peer catch-up page so node 2 crosses LAG and leaves epoch 0.
    let proposals: Vec<_> = (0..rs[0].commit_index())
        .filter_map(|s| rs[0].log_state.decision_proposal(Slot(s)).cloned())
        .collect();
    let env = Envelope {
        cluster_id: rs[2].wire.cluster_id,
        from: NodeId(0),
        to: NodeId(2),
        commit_index: rs[0].commit_index(),
        from_incarnation: 1,
        broadcast: false,
    };
    let page =
        Message { env, body: Body::Entries { first: Slot(0), proposals, content: Vec::new() } }.encode();
    rs[2].handle(t0, Input::Message(page)).unwrap();
    let mut out = Vec::new();
    rs[2].poll_actions(&mut out);
    assert!(!rs[2].is_member());
    assert!(!rs[2].entries.has_relayed(), "leaving epoch must hand relayed entries back for forwarding");
    let forwarded = out.iter().any(|a| match a {
        Action::Send(o) => {
            members(&[0, 1]).contains(&o.to)
                && crate::codec::Packet::decode(&o.frame.to_bytes(), &rs[2].wire)
                    .is_ok_and(|p| p.bodies.iter().any(|b| matches!(b, Body::Forward { .. })))
        }
        _ => false,
    });
    assert!(forwarded, "relayed entry must be forwarded to new epoch members");
}

#[test]
fn check_entries_rejects_unplaced_own_entry() {
    let mut r = replica_as(0);
    r.entries.insert_own(ProposalId(99), Timestamp(0), Kind::App);
    assert!(r.check_entries().is_err());
}

#[test]
fn note_request_rtt_requires_strictly_more_than_half_retransmit_when_resent() {
    let run = |add_one: bool| {
        let (mut r, slot, own) = leading();
        let half = r.cfg.retransmit_interval_ns() / 2;
        assert_eq!(half * 2, r.cfg.retransmit_interval_ns());
        assert_eq!(resend_gaps(&mut r, slot, 1), [100]);
        let delay = if add_one { half + 1 } else { half };
        let at = r.now.after(delay);
        decide_at_the_first_step(&mut r, at, slot, &own);
        r.pacing.request_rtt()
    };
    assert_eq!(run(false), None);
    assert_eq!(run(true), Some(25 * MS + 1));
}

#[test]
fn slot_pace_at_bypasses_for_each_isolated_guard() {
    let paced_replica = || {
        let mut c = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [1; 32]);
        c.tune_in_flight_slots = true;
        c.max_in_flight_slots = 8;
        c.max_batch_bytes = 256;
        let mut r = Replica::bootstrap(c, Timestamp(0)).unwrap();
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        r.set_in_flight_slots(4).unwrap();
        r.pacing.set_request_rtt_for_test(80_000_000);
        r.propose(Timestamp(1_000_000), Bytes::from_static(b"first")).unwrap();
        r.poll_actions(&mut out);
        r.propose(Timestamp(1_000_000), Bytes::from_static(b"second")).unwrap();
        r.poll_actions(&mut out);
        assert!(r.slot_pace_at().is_some());
        r
    };
    // 1. !proposes_directly()
    let mut r = paced_replica();
    r.watch.assume_usual_disk(1_000);
    r.watch.disk_issued(99, Timestamp(0));
    r.watch.disk_decided_elsewhere(Timestamp(1_000_001));
    r.now = Timestamp(1_000_000 + r.cfg.hedge_max_ns() + 10);
    r.pacing.set_last_slot_started_for_test(r.now);
    assert!(r.leads_now() && !r.proposes_directly());
    assert_eq!(r.slot_pace_at(), None);
    // 2. members.len() <= 1
    let mut c1 = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0)], [1; 32]);
    c1.tune_in_flight_slots = true;
    c1.max_in_flight_slots = 8;
    c1.max_batch_bytes = 256;
    let mut r1 = Replica::bootstrap(c1, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r1.poll_actions(&mut out);
    r1.set_in_flight_slots(4).unwrap();
    r1.pacing.set_request_rtt_for_test(80_000_000);
    r1.propose(Timestamp(1_000_000), Bytes::from_static(b"first")).unwrap();
    r1.poll_actions(&mut out);
    r1.entries.submit(Timestamp(1_000_000), item(0, 99, Bytes::from_static(b"second")));
    assert_eq!(r1.proposers.len(), 1);
    assert!(r1.entries.proposable(true));
    assert!(r1.pacing.last_slot_started().is_some());
    assert_eq!(r1.slot_pace_at(), None);
    // 3. proposers.is_empty()
    let mut c3 = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [1; 32]);
    c3.tune_in_flight_slots = true;
    c3.max_in_flight_slots = 8;
    c3.max_batch_bytes = 256;
    let mut r3 = Replica::bootstrap(c3, Timestamp(0)).unwrap();
    r3.set_in_flight_slots(4).unwrap();
    r3.pacing.set_request_rtt_for_test(80_000_000);
    r3.now = Timestamp(1_000_000);
    r3.pacing.set_last_slot_started_for_test(Timestamp(1_000_000));
    r3.entries.submit(Timestamp(1_000_000), item(0, 1, Bytes::from_static(b"a")));
    assert!(r3.proposers.is_empty());
    assert_eq!(r3.slot_pace_at(), None);
    // 4. proposers.len() >= cap with cap = 2 > 1
    let mut r4 = paced_replica();
    r4.set_in_flight_slots(2).unwrap();
    r4.handle_timeout(Timestamp(41_000_000)).unwrap();
    out.clear();
    r4.poll_actions(&mut out);
    r4.entries.submit(r4.now, item(0, 99, Bytes::from_static(b"c")));
    r4.pacing.set_last_slot_started_for_test(r4.now);
    assert_eq!(r4.active_window(), 2);
    assert_eq!(r4.proposers.len(), 2);
    assert_eq!(r4.slot_pace_at(), None);
    // 5. waiting().is_some()
    let mut r5 = paced_replica();
    let _ = r5.entries.new_batch(&[Piece::Entry(item(0, 99, Bytes::from_static(b"w")))]);
    assert!(r5.entries.waiting().is_some());
    assert_eq!(r5.slot_pace_at(), None);
    // 6. has_relayed()
    let mut r6 = paced_replica();
    let relayed = alloc::vec![Piece::Entry(item(1, 77, Bytes::from_static(b"rel")))];
    assert!(r6.entries.received(relayed, false, 64, r6.now));
    assert!(!r6.entries.pending_exceeds(128));
    assert_eq!(r6.slot_pace_at(), None);
    // 7. pending_urgent(max)
    let mut r7 = paced_replica();
    let mut urgent = item(0, 99, Bytes::new());
    urgent.kind = Kind::Barrier;
    r7.entries.submit(r7.now, urgent);
    assert!(r7.entries.pending_urgent(256) && !r7.entries.pending_exceeds(128));
    assert_eq!(r7.slot_pace_at(), None);
    // 8. pending_exceeds(max / 2) & max / 2 -> max * 2
    let mut r8 = paced_replica();
    r8.entries.submit(r8.now, item(0, 99, Bytes::from(alloc::vec![b'a'; 140])));
    assert!(!r8.entries.pending_urgent(256) && r8.entries.pending_exceeds(128));
    assert_eq!(r8.slot_pace_at(), None);
}
