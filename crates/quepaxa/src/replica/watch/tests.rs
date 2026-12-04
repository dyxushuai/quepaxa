//! Unit tests directly against the `Watch`, `Forwards`, and `Disk` seams.

use alloc::vec;

use super::forwards::Forwards;
use super::{StepAside, Watch};
use crate::types::{NodeId, ProposalId, Timestamp};

const MS: u64 = 1_000_000;

#[test]
fn target_run_tracks_first_unanswered_forward_and_lifts_suspicion() {
    let mut w = Watch::default();
    let order = [NodeId(0), NodeId(1), NodeId(2)];

    assert_eq!(w.first_unsuspected(&order, NodeId(2)), NodeId(0));
    w.note_forwarded(NodeId(0), Timestamp(10 * MS));
    w.note_forwarded(NodeId(0), Timestamp(15 * MS));
    assert_eq!(w.forwarded_since(NodeId(0)), Some(Timestamp(10 * MS)));
    assert_eq!(w.last_forward_to(NodeId(0)), Some(Timestamp(15 * MS)));
    assert_eq!(w.asked_target(), Some(NodeId(0)));

    // Suspecting preserves the first unanswered forward timestamp (10 ms) for reply-delay learning.
    w.suspect_target(NodeId(0), NodeId(2), Timestamp(30 * MS));
    assert!(w.is_suspected(NodeId(0)));
    assert_eq!(w.asked_target(), None);
    assert_eq!(w.first_unsuspected(&order, NodeId(2)), NodeId(1));

    // Hearing from the suspected leader at 50 ms lifts suspicion and records sample 50 - 10 = 40 ms.
    w.heard_from(NodeId(0), Timestamp(50 * MS), 500 * MS);
    assert!(!w.is_suspected(NodeId(0)));
    assert_eq!(w.reply_delay(NodeId(0)), Some(40 * MS));
    assert_eq!(w.last_heard(NodeId(0)), Some(Timestamp(50 * MS)));
    assert_eq!(w.first_unsuspected(&order, NodeId(2)), NodeId(0));
}

#[test]
fn forwards_authoritative_ack_state_and_coalescing_transitions() {
    let mut fwd = Forwards::default();
    let id1 = ProposalId(1);
    let id2 = ProposalId(2);

    // Send seq 0 with id1 at 10 ms, then seq 1 with id1 + id2 at 20 ms (re-forward supersedes id1).
    let seq0 = fwd.sent(NodeId(0), vec![id1], vec![], Timestamp(10 * MS), Timestamp(100 * MS));
    assert_eq!(fwd.oldest_unacked(), Some((id1, Timestamp(10 * MS))));
    let seq1 = fwd.sent(NodeId(0), vec![id1, id2], vec![], Timestamp(20 * MS), Timestamp(110 * MS));
    assert_eq!(fwd.oldest_unacked(), Some((id1, Timestamp(20 * MS))));
    assert!(!fwd.is_acked(id1));

    // Acking old seq0 does not ack id1 because seq1 is latest.
    fwd.acked(NodeId(0), &[seq0], Timestamp(25 * MS));
    assert!(!fwd.is_acked(id1));
    assert_eq!(fwd.oldest_unacked(), Some((id1, Timestamp(20 * MS))));

    // Acking seq1 transitions both id1 and id2 to Acked and clears unacked_by_time.
    // seq0 had sample 15 ms -> ack_delay = 15 ms; seq1 had sample 10 ms -> 15 - 15/8 + 10/8.
    fwd.acked(NodeId(0), &[seq1], Timestamp(30 * MS));
    assert!(fwd.is_acked(id1));
    assert!(fwd.is_acked(id2));
    assert_eq!(fwd.oldest_unacked(), None);
    assert_eq!(fwd.ack_delay(NodeId(0)), Some(15 * MS - 15 * MS / 8 + 10 * MS / 8));

    // Target-side coalescing: first forward acks immediately, second within cooldown coalesces,
    // and stepping aside drops pending coalesced acks cleanly.
    let every = 20 * MS;
    assert_eq!(
        fwd.ack_forward(NodeId(1), Some(10), Timestamp(100 * MS), every, StepAside::Active),
        Some(vec![10])
    );
    assert_eq!(fwd.ack_forward(NodeId(1), Some(11), Timestamp(105 * MS), every, StepAside::Active), None);
    assert_eq!(fwd.next_ack_due(), Some(Timestamp(120 * MS)));
    assert!(fwd.flush_due_acks(Timestamp(119 * MS), StepAside::Active).is_empty());
    assert_eq!(fwd.flush_due_acks(Timestamp(120 * MS), StepAside::Active), vec![(NodeId(1), vec![11])]);
    assert_eq!(fwd.ack_forward(NodeId(1), Some(12), Timestamp(125 * MS), every, StepAside::Active), None);
    assert_eq!(fwd.next_ack_due(), Some(Timestamp(140 * MS)));
    assert!(fwd.flush_due_acks(Timestamp(140 * MS), StepAside::Aside).is_empty());
    assert_eq!(fwd.next_ack_due(), None);
}

#[test]
fn watch_step_aside_and_leader_talking_seams() {
    let mut w = Watch::default();
    let leader = NodeId(0);
    let me = NodeId(1);

    // No heard timestamp -> leader not talking.
    assert!(!w.is_leader_talking(leader, me, Timestamp(10 * MS), 80 * MS, 320 * MS));
    w.heard_from(leader, Timestamp(10 * MS), 500 * MS);
    assert!(w.is_leader_talking(leader, me, Timestamp(20 * MS), 80 * MS, 320 * MS));

    // Forward unanswered for >= hedge_delay makes leader_talking false even if heard recently.
    w.note_forwarded(leader, Timestamp(25 * MS));
    assert!(w.is_leader_talking(leader, me, Timestamp(50 * MS), 80 * MS, 320 * MS));
    assert!(!w.is_leader_talking(leader, me, Timestamp(105 * MS), 80 * MS, 320 * MS));

    // StepAside latch transitions only on change.
    assert!(!w.is_aside());
    assert_eq!(w.step_aside(), StepAside::Active);
    w.seed_aside(StepAside::Aside);
    assert!(w.is_aside());
    assert_eq!(w.step_aside(), StepAside::Aside);
}
