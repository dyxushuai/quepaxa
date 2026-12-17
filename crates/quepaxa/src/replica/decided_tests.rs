//! `Decided` names a value by key: the receiver resolves it from what it holds, else catches
//! up from the sender, on the retransmit timer until it learns the slot.

use super::tests::{from_peer, proposal, r_wire, replica_as};
use super::*;
use crate::api::Input;
use crate::batch::{self, Entry, Item, Kind};
use crate::codec::reply_proposal;
use crate::proposal::{LEADER_PRIORITY, Proposal};
use crate::types::ProposalId;
use bytes::Bytes;

fn with_value(p: Proposal, value: &'static [u8]) -> Proposal {
    let item = Item {
        entry: Entry {
            origin: p.key.origin,
            incarnation: p.key.incarnation,
            id: ProposalId(p.key.seq),
            payload: Bytes::from_static(value),
        },
        kind: Kind::App,
    };
    Proposal { value: batch::encode(&[item]), ..p }
}

fn sent(r: &mut Replica) -> Vec<(NodeId, Body)> {
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    let sends = out.into_iter().flat_map(|a| match a {
        Action::Send(o) => alloc::vec![o],
        Action::Persist { then, .. } => then,
        _ => Vec::new(),
    });
    sends
        .flat_map(|o| {
            let to = o.to;
            crate::codec::Packet::decode(&o.frame.to_bytes(), &r_wire())
                .unwrap()
                .bodies
                .into_iter()
                .map(move |b| (to, b))
        })
        .collect()
}

fn catch_ups(sent: &[(NodeId, Body)]) -> Vec<(NodeId, Slot)> {
    sent.iter()
        .filter_map(|(to, b)| match b {
            Body::CatchUp { from } => Some((*to, *from)),
            _ => None,
        })
        .collect()
}

fn decided_value(r: &Replica, slot: u64) -> Option<Bytes> {
    r.log_state.decision_value(Slot(slot)).cloned()
}

#[test]
fn a_decision_resolves_from_the_registers_first_value() {
    let mut r = replica_as(1);
    let p = with_value(proposal(LEADER_PRIORITY, 0, 0), b"first");
    r.handle(
        Timestamp(1),
        from_peer(0, 1, Body::RecordRequest { slot: Slot(0), step: 4, proposal: p.clone() }),
    )
    .unwrap();
    sent(&mut r);
    r.handle(Timestamp(2), from_peer(0, 1, Body::decided(Slot(0), p.clone()))).unwrap();
    assert!(catch_ups(&sent(&mut r)).is_empty());
    assert_eq!(decided_value(&r, 0), Some(p.value));
    assert!(r.unresolved.is_empty());
}

#[test]
fn a_decision_resolves_from_the_registers_previous_aggregate() {
    let mut r = replica_as(1);
    let p = with_value(proposal(7, 0, 0), b"prev");
    let q = with_value(proposal(9, 2, 0), b"next");
    for (step, v) in [(4, &p), (5, &q)] {
        let body = Body::RecordRequest { slot: Slot(0), step, proposal: v.clone() };
        r.handle(Timestamp(1), from_peer(0, 1, body)).unwrap();
        sent(&mut r);
    }
    let reg = r.log_state.register(Slot(0)).unwrap();
    assert!(reg.first.as_ref().is_some_and(|f| f.key == q.key));
    assert!(reg.prev_agg.as_ref().is_some_and(|a| a.key == p.key));
    r.handle(Timestamp(2), from_peer(0, 1, Body::decided(Slot(0), p.clone()))).unwrap();
    assert!(catch_ups(&sent(&mut r)).is_empty());
    assert_eq!(decided_value(&r, 0), Some(p.value));
}

#[test]
fn a_decision_resolves_from_the_proposers_own_value() {
    let mut r = replica_as(0);
    r.propose(Timestamp(1), Bytes::from_static(b"mine")).unwrap();
    sent(&mut r);
    let own = r.proposers[&Slot(0)].prop.request_for(NodeId(1)).unwrap().clone();
    // Only the proposer holds it: no register, no local batch.
    r.log_state.clear_registers_for_test();
    r.entries.applied(own.key.seq);
    assert!(r.entries.batch_value(own.key).is_none());
    r.handle(Timestamp(2), from_peer(1, 0, Body::decided(Slot(0), own.clone()))).unwrap();
    assert!(catch_ups(&sent(&mut r)).is_empty());
    assert_eq!(decided_value(&r, 0), Some(own.value));
}

#[test]
fn a_decision_resolves_from_a_value_a_recorder_reported() {
    let mut r = replica_as(0);
    r.propose(Timestamp(1), Bytes::from_static(b"mine")).unwrap();
    sent(&mut r);
    let own = r.proposers[&Slot(0)].prop.request_for(NodeId(1)).unwrap().clone();
    // Recorder 1 reports another proposer's value first; only the proposer saw it.
    let other = with_value(proposal(3, 2, 0), b"theirs");
    let reply = Body::RecordReply {
        slot: Slot(0),
        req_incarnation: 1,
        req_step: 4,
        step: 4,
        first: Some(reply_proposal(&other, own.key)),
        prev_agg: None,
    };
    r.handle(Timestamp(2), from_peer(1, 0, reply)).unwrap();
    sent(&mut r);
    assert!(
        r.log_state.register(Slot(0)).is_none_or(|g| g.first.as_ref().is_none_or(|f| f.key != other.key))
    );
    r.handle(Timestamp(3), from_peer(1, 0, Body::decided(Slot(0), other.clone()))).unwrap();
    assert!(catch_ups(&sent(&mut r)).is_empty());
    assert_eq!(decided_value(&r, 0), Some(other.value));
}

#[test]
fn an_unknown_value_is_caught_up_from_the_sender_and_retried_on_the_timer() {
    let mut r = replica_as(1);
    let p = with_value(proposal(1, 0, 0), b"unseen");
    r.handle(Timestamp(1), from_peer(0, 1, Body::decided(Slot(0), p.clone()))).unwrap();
    assert_eq!(catch_ups(&sent(&mut r)), [(NodeId(0), Slot(0))]);
    assert_eq!(r.metrics().slots_decided, 0);
    // A repeat announcement asks nothing more: one request per slot until the timer.
    r.handle(Timestamp(2), from_peer(0, 1, Body::decided(Slot(0), p.clone()))).unwrap();
    assert!(catch_ups(&sent(&mut r)).is_empty());
    let due = Timestamp(1).after(r.cfg.retransmit_interval_ns());
    assert_eq!(r.next_deadline(), Some(due));
    r.handle_timeout(due).unwrap();
    // The decider may be gone: the retry goes to the slot's next member.
    assert_eq!(catch_ups(&sent(&mut r)), [(NodeId(2), Slot(0))]);
    let entries = Body::Entries { first: Slot(0), proposals: alloc::vec![p.clone()], content: Vec::new() };
    r.handle(due, from_peer(2, 1, entries)).unwrap();
    sent(&mut r);
    assert_eq!(decided_value(&r, 0), Some(p.value));
    assert!(r.unresolved.is_empty(), "learning the slot clears its retry");
    let later = due.after(r.cfg.retransmit_interval_ns());
    r.handle_timeout(later).unwrap();
    assert!(catch_ups(&sent(&mut r)).is_empty());
}

#[test]
fn unresolved_slots_share_one_catch_up_per_peer() {
    let mut r = replica_as(1);
    let mut asked = Vec::new();
    for slot in 0..3 {
        let p = proposal(1, 0, slot);
        r.handle(Timestamp(1), from_peer(0, 1, Body::decided(Slot(slot), p))).unwrap();
        asked.extend(catch_ups(&sent(&mut r)));
    }
    assert_eq!(asked, [(NodeId(0), Slot(0)), (NodeId(0), Slot(1)), (NodeId(0), Slot(2))]);
    r.handle_timeout(Timestamp(1).after(r.cfg.retransmit_interval_ns())).unwrap();
    assert_eq!(catch_ups(&sent(&mut r)), [(NodeId(2), Slot(0))]);
}

/// Far ahead, a slot is not asked for at once (bulk catch-up is under way), but it is
/// remembered: bulk catch-up stops a slot short of the peers, so the timer asks for it.
#[test]
fn a_decision_far_ahead_is_asked_for_on_the_timer() {
    let mut r = replica_as(1);
    let far = Slot(4 * r.window());
    let p = with_value(proposal(1, 0, 9), b"far");
    r.handle(Timestamp(1), from_peer(0, 1, Body::decided(far, p.clone()))).unwrap();
    assert!(catch_ups(&sent(&mut r)).is_empty());
    let due = Timestamp(1).after(r.cfg.retransmit_interval_ns());
    r.handle_timeout(due).unwrap();
    assert!(catch_ups(&sent(&mut r)).contains(&(NodeId(2), far)));
    r.handle(
        due,
        from_peer(2, 1, Body::Entries { first: far, proposals: alloc::vec![p.clone()], content: Vec::new() }),
    )
    .unwrap();
    sent(&mut r);
    assert_eq!(decided_value(&r, far.0), Some(p.value));
    assert!(r.unresolved.is_empty());
}

#[test]
fn decided_broadcast_advertises_the_advanced_held_prefix() {
    let mut r0 = replica_as(0);
    let p0 = with_value(proposal(LEADER_PRIORITY, 0, 0), b"slot0");
    let p1 = with_value(proposal(LEADER_PRIORITY, 2, 1), b"slot1");
    // Replica 0 already learned slot 1 while a peer missed it; held is still 0.
    r0.learn(Slot(1), p1, false, Some(NodeId(2)), false);
    sent(&mut r0);
    assert_eq!(r0.log_state.held(), 0);

    // Deciding slot 0 with broadcast advances held to 2 before encoding Decided,
    // so peers hear commit_index = 2 rather than the stale 0.
    r0.learn(Slot(0), p0.clone(), true, None, false);
    let mut out = Vec::new();
    r0.poll_actions(&mut out);
    let decided_to_n1 = out
        .into_iter()
        .find_map(|a| match a {
            Action::Send(o) if o.to == NodeId(1) => {
                let pkt = crate::codec::Packet::decode(&o.frame.to_bytes(), &r_wire()).unwrap();
                pkt.bodies
                    .iter()
                    .any(|b| matches!(b, Body::Decided { slot: Slot(0), .. }))
                    .then_some((o, pkt))
            }
            _ => None,
        })
        .expect("Decided broadcast for slot 0 to n1");
    assert_eq!(
        decided_to_n1.1.env.commit_index, 2,
        "Decided envelope must carry the post-learn held prefix (2), not stale 0"
    );

    // Feeding that message to n1 (which already knows slot 0's value from a record request)
    // commits slot 0 AND schedules slot 1 in `seen`, so n1 cannot stall behind in a quiet cluster.
    let mut r1 = replica_as(1);
    r1.handle(Timestamp(1), from_peer(0, 1, Body::RecordRequest { slot: Slot(0), step: 4, proposal: p0 }))
        .unwrap();
    sent(&mut r1);
    r1.handle(Timestamp(2), Input::Message(decided_to_n1.0.frame.into_bytes())).unwrap();
    sent(&mut r1);
    assert_eq!(r1.commit_index(), 1);
    assert!(r1.seen.contains_key(&Slot(1)), "n1 must schedule slot 1 after hearing commit_index = 2");
    assert!(r1.next_deadline().is_some());
}

#[test]
fn on_decided_rejects_past_max_slot_and_advance_committed_prunes_seen() {
    use crate::core_state::CoreState;
    use crate::dedup::Dedup;
    use crate::schedule::Schedule;
    use crate::types::MAX_SLOT;

    // Recover at committed == MAX_SLOT so MAX_SLOT + 1 is within committed + 4 * window:
    // on_decided must still reject it via !is_valid_slot(slot).
    let members = alloc::vec![NodeId(0), NodeId(1), NodeId(2)];
    let old_cs = CoreState {
        cluster_id: [1u8; 16],
        next: MAX_SLOT,
        leaders: members.clone(),
        schedule: Schedule::with_order(members.clone()),
        dedup: Dedup::default(),
    }
    .encode();
    let cfg = crate::api::Config::new([2u8; 16], NodeId(0), members, [7; 32]);
    let mut r_max = Replica::recover_new_cluster(cfg, Slot(MAX_SLOT - 1), old_cs, Timestamp(0)).unwrap();
    sent(&mut r_max);
    let key = ValueKey { origin: NodeId(1), incarnation: 1, seq: 9 };
    r_max.on_decided(NodeId(1), Slot(MAX_SLOT + 1), 1, key);
    assert!(r_max.unresolved.is_empty(), "slots above MAX_SLOT must never enter unresolved");

    // advance_committed pops seen slots < committed and keeps slots >= committed.
    let mut r = replica_as(0);
    r.seen.insert(Slot(0), Timestamp(1));
    r.seen.insert(Slot(5), Timestamp(1));
    r.learn(Slot(0), proposal(LEADER_PRIORITY, 0, 0), false, None, false);
    sent(&mut r);
    assert!(!r.seen.contains_key(&Slot(0)));
    assert!(r.seen.contains_key(&Slot(5)));
}

#[test]
fn emit_commits_and_retain_watch_peers_prune_departed_peers_only_on_reconfig() {
    use crate::batch::{self, Entry, Item, Kind};
    use crate::schedule::{LAG, encode_change};
    use crate::types::ProposalId;

    let mut r = replica_as(0);
    r.watch.seed_heard(NodeId(99), Timestamp(10));
    r.watch.seed_ack_delay(NodeId(99), 500);

    // Normal (non-reconfig) slot emission must NOT prune watch peers.
    r.learn(Slot(0), with_value(proposal(LEADER_PRIORITY, 0, 0), b"normal"), false, None, false);
    sent(&mut r);
    assert_eq!(r.watch.last_heard(NodeId(99)), Some(Timestamp(10)));
    assert_eq!(r.watch.ack_delay(NodeId(99)), Some(500));

    // Reconfiguration slot emission calls retain_watch_peers, pruning departed peer 99 from both
    // Watch::peers and Forwards::ack_delay while keeping current and upcoming members.
    let change = encode_change(0, &[NodeId(0), NodeId(1), NodeId(3)]);
    let reconfig_val = batch::encode(&[Item {
        entry: Entry::new(NodeId(0), 1, ProposalId(1), change),
        kind: Kind::Reconfigure,
    }]);
    r.watch.seed_heard(NodeId(3), Timestamp(20));
    r.watch.seed_ack_delay(NodeId(3), 300);
    r.learn(
        Slot(1),
        Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey { origin: NodeId(0), incarnation: 1, seq: 1 },
            value: reconfig_val,
        },
        false,
        None,
        false,
    );
    sent(&mut r);
    assert_eq!(r.watch.last_heard(NodeId(99)), None);
    assert_eq!(r.watch.ack_delay(NodeId(99)), None);
    assert_eq!(r.watch.last_heard(NodeId(3)), Some(Timestamp(20)));
    assert_eq!(r.watch.ack_delay(NodeId(3)), Some(300));

    // Exercise all three disjuncts of retain_watch_peers independently:
    // epoch 0 (applied = 0): [0, 1, 2]; epoch 1 (from LAG+1, committed = LAG+1): [0, 1, 3];
    // epoch 2 (latest, from 2*LAG+1): [0, 1, 4]. Peer 99 is in none.
    let mut r2 = replica_as(0);
    let c1 = encode_change(0, &[NodeId(0), NodeId(1), NodeId(3)]);
    let v1 = batch::encode(&[Item {
        entry: Entry::new(NodeId(0), 1, ProposalId(10), c1),
        kind: Kind::Reconfigure,
    }]);
    r2.log_state.learn_slot(
        Slot(0),
        Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey { origin: NodeId(0), incarnation: 1, seq: 10 },
            value: v1,
        },
    );
    for s in 1..=LAG {
        r2.log_state.learn_slot(Slot(s), proposal(LEADER_PRIORITY, 0, 10 + s));
    }
    let c2 = encode_change(1, &[NodeId(0), NodeId(1), NodeId(4)]);
    let v2 = batch::encode(&[Item {
        entry: Entry::new(NodeId(0), 1, ProposalId(200), c2),
        kind: Kind::Reconfigure,
    }]);
    r2.log_state.learn_slot(
        Slot(LAG + 1),
        Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey { origin: NodeId(0), incarnation: 1, seq: 200 },
            value: v2,
        },
    );
    r2.log_state.advance_committed(NodeId(0), |_| {});
    assert_eq!(r2.log_state.emitted(), 0);
    assert_eq!(r2.log_state.committed(), LAG + 2);
    for peer in [NodeId(2), NodeId(3), NodeId(4), NodeId(99)] {
        r2.watch.seed_heard(peer, Timestamp(5));
        r2.watch.seed_ack_delay(peer, 100);
    }
    r2.retain_watch_peers();
    assert_eq!(r2.watch.last_heard(NodeId(2)), Some(Timestamp(5)), "applied-only peer retained");
    assert_eq!(r2.watch.last_heard(NodeId(3)), Some(Timestamp(5)), "committed-only peer retained");
    assert_eq!(r2.watch.last_heard(NodeId(4)), Some(Timestamp(5)), "latest-only peer retained");
    assert_eq!(r2.watch.last_heard(NodeId(99)), None, "departed peer pruned");
    assert_eq!(r2.watch.ack_delay(NodeId(99)), None, "departed peer forward ack_delay pruned");
}
