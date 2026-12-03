//! Direct unit tests on [`Custody`]'s seam plus end-to-end waiter retention,
//! compaction, and fencing checks.

use alloc::vec::Vec;
use bytes::Bytes;

use super::fetch::{FetchTiming, ForwardStage};
use super::{Custody, Disseminated, FetchPhase, FetchServe, ForwardTarget};
use crate::api::{Action, Config, Input};
use crate::batch::{self, DataId, Entry, Item, Kind, Piece, Ref};
use crate::codec::Body;
use crate::content::Store;
use crate::crc::crc32c;
use crate::dedup::Dedup;
use crate::proposal::{Proposal, ValueKey};
use crate::replica::Replica;
use crate::replica::tests::{data_id, from_peer};
use crate::types::{MAX_SLOT, NodeId, ProposalId, Slot, Timestamp};

fn mk_chunk(origin: u32, seq: u64, fill: u8) -> (DataId, Bytes, Ref) {
    let e = Entry {
        origin: NodeId(origin),
        incarnation: 1,
        id: ProposalId(seq),
        payload: Bytes::from(alloc::vec![fill; 70]),
    };
    let bytes = batch::encode(&[Item { entry: e, kind: Kind::App }]);
    let id = data_id(origin, seq);
    let rf = Ref { id, len: bytes.len() as u32, crc: crc32c(&bytes) };
    (id, bytes, rf)
}

fn ring_of(_slot: Slot, _origin: NodeId, first: NodeId) -> Vec<NodeId> {
    alloc::vec![first, NodeId(2)]
}

#[test]
fn custody_leases_rule_p_parked_and_fetch_phase_transitions() {
    let (id_a, bytes_a, ref_a) = mk_chunk(2, 10, 0x11);
    let (id_b, bytes_b, ref_b) = mk_chunk(2, 11, 0x22);
    let dedup = Dedup::default();
    let mut custody = Custody::new(Store::new(1024));
    let timing = FetchTiming { now: Timestamp(100), interval: 50, hedge_max: 200 };

    // 1. Rule P holds waiting_proposers and keeps already-present sibling refs until unblocked.
    custody.stage_entry_batch(id_a, bytes_a.clone(), ref_a.crc);
    let missing = custody.pin_for_proposer(Slot(1), &[ref_a, ref_b], |_| false).expect("valid refs");
    assert_eq!(missing, alloc::vec![ref_b]);
    assert_eq!(custody.active_waiter_slot(id_b), Some(Slot(1)));
    assert!(custody.get(&id_a).is_some(), "sibling ref kept for waiting proposer");

    // Grace fetch starts in Grace phase, upgrades to Sent when eviction/zero-grace arrives.
    let initial = custody.fetch_refs_after(Slot(5), NodeId(1), &[ref_b], 30, timing, ring_of);
    assert!(initial.is_empty());
    assert!(matches!(custody.fetches[&id_b].phase, FetchPhase::Grace { send_at: Timestamp(130) }));
    let upgraded = custody.fetch_refs_after(Slot(2), NodeId(1), &[ref_b], 0, timing, ring_of);
    assert_eq!(upgraded, alloc::vec![(Slot(1), NodeId(1), alloc::vec![id_b])]);
    assert!(matches!(
        custody.fetches[&id_b].phase,
        FetchPhase::Sent { attempt: 0, retry_at: Timestamp(150) }
    ));

    // Arrival of id_b wakes proposer at Slot(1), pinning clears waiting lease safely.
    let wakeups = custody.on_data(id_b, bytes_b, &dedup).unwrap();
    assert_eq!(wakeups.ready_proposers, alloc::vec![Slot(1)]);
    assert_eq!(custody.pin_for_proposer(Slot(1), &[ref_a, ref_b], |_| false), Ok(Vec::new()));
    custody.reconcile_refs(wakeups.release_candidates, |_| false);
    assert!(custody.active_waiter_slot(id_b).is_none());

    // 2. Parked request ignores stale steps, replaces newer steps, and wakes on data.
    let (id_p1, _bytes_p1, ref_p1) = mk_chunk(2, 12, 0x33);
    let (id_p2, bytes_p2, ref_p2) = mk_chunk(2, 13, 0x44);
    let p_old = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 1 },
        value: batch::encode_pieces(&[Piece::Ref(ref_p1)]),
    };
    let p_new = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 2 },
        value: batch::encode_pieces(&[Piece::Ref(ref_p2)]),
    };
    assert!(custody.park_request(Slot(4), NodeId(1), 6, p_old.clone(), |_| false));
    let _ = custody.fetch_refs_after(Slot(4), NodeId(1), &[ref_p1], 0, timing, ring_of);
    assert!(!custody.park_request(Slot(4), NodeId(1), 4, p_old, |_| false));
    assert!(custody.park_request(Slot(4), NodeId(1), 8, p_new, |_| false));
    let _ = custody.fetch_refs_after(Slot(4), NodeId(1), &[ref_p2], 0, timing, ring_of);
    assert_eq!(custody.active_waiter_slot(id_p1), None);
    assert_eq!(custody.active_waiter_slot(id_p2), Some(Slot(4)));
    let w2 = custody.on_data(id_p2, bytes_p2, &dedup).unwrap();
    assert_eq!(w2.ready_parked.len(), 1);
    assert_eq!(w2.ready_parked[0].0, Slot(4));

    // 3. serve_fetch validates bounds and reports Compacted below floor.
    assert!(matches!(custody.serve_fetch(Slot(MAX_SLOT + 1), alloc::vec![id_a], 0), FetchServe::Rejected));
    assert!(matches!(custody.serve_fetch(Slot(0), Vec::new(), 0), FetchServe::Rejected));
    let missing_id = data_id(2, 99);
    let FetchServe::Reply { data, compacted } =
        custody.serve_fetch(Slot(2), alloc::vec![id_a, missing_id], 5)
    else {
        panic!("expected reply");
    };
    assert_eq!(data, alloc::vec![(id_a, bytes_a)]);
    assert_eq!(compacted, Some(Slot(4)));

    // 4. Staged forwards preserve MAX_SLOT across retry and disappear on fence.
    let (id_f, _, ref_f) = mk_chunk(2, 14, 0x55);
    let item_f = Item {
        entry: Entry {
            origin: NodeId(2),
            incarnation: 1,
            id: ProposalId(9),
            payload: Bytes::from_static(b"x"),
        },
        kind: Kind::App,
    };
    let stage = custody.stage_forward(
        NodeId(1),
        1,
        ForwardTarget::Pending,
        alloc::vec![Piece::Ref(ref_f), Piece::Entry(item_f)],
        8,
        timing,
    );
    assert_eq!(stage, ForwardStage::New);
    let _ = custody.fetch_refs_after(Slot(MAX_SLOT), NodeId(1), &[ref_f], 10, timing, ring_of);
    assert_eq!(custody.fetch_slot(id_f), Some(Slot(MAX_SLOT)));
    custody.fence();
    assert!(custody.check_fetch_slots().is_ok());
    assert_eq!(custody.earliest_deadline(), None);
}

#[test]
fn waiter_retention_compaction_and_fencing_invariants() {
    let (id_a, bytes_a, ref_a) = mk_chunk(2, 20, 20);
    let (id_b, bytes_b, ref_b) = mk_chunk(2, 21, 21);
    let other_id = data_id(2, 99);
    let prop_ab = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 20 },
        value: batch::encode_pieces(&[Piece::Ref(ref_a), Piece::Ref(ref_b)]),
    };

    let mut c = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [9; 32]);
    c.max_batch_bytes = 128;
    c.max_in_flight_slots = 1;
    c.inline_batch_bytes = 64;
    let mut r = Replica::new(c, [], Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    for a in out.drain(..) {
        if let Action::Persist { id, .. } = a {
            r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
        }
    }

    assert_eq!(r.custody.active_waiter_slot(id_a), None);
    r.custody.note_missing_slot(Slot(5), None, alloc::vec![ref_a, ref_b]);
    assert_eq!(r.custody.active_waiter_slot(id_a), Some(Slot(5)));
    assert_eq!(r.custody.active_waiter_slot(other_id), None);
    r.raise_floor_content(6);

    r.park_request(Slot(3), NodeId(2), 4, prop_ab.clone(), &[ref_a, ref_b]);
    out.clear();
    r.poll_actions(&mut out);
    assert_eq!(r.custody.active_waiter_slot(id_a), Some(Slot(3)));
    assert_eq!(r.custody.active_waiter_slot(other_id), None);
    r.custody.clear_parked_slot(Slot(3), |_| false);

    r.propose(Timestamp(2), Bytes::from_static(b"p")).unwrap();
    r.poll_actions(&mut out);
    for a in out.drain(..) {
        if let Action::Persist { id, .. } = a {
            r.handle(Timestamp(2), Input::Persisted(id)).unwrap();
        }
    }
    let reply = Body::RecordReply {
        slot: Slot(0),
        req_step: 4,
        step: 5,
        first: Some(crate::codec::WireProposal {
            priority: 9,
            key: prop_ab.key,
            value: Some(prop_ab.value.clone()),
        }),
        prev_agg: None,
    };
    r.handle(Timestamp(3), from_peer(2, 0, reply)).unwrap();
    r.poll_actions(&mut out);
    out.clear();
    assert_eq!(r.custody.active_waiter_slot(id_a), Some(Slot(0)));
    assert_eq!(r.custody.active_waiter_slot(other_id), None);

    r.handle(Timestamp(4), from_peer(2, 0, Body::Data { id: id_a, bytes: bytes_a })).unwrap();
    r.poll_actions(&mut out);
    out.clear();
    assert!(r.proposers[&Slot(0)].is_waiting_content());
    assert!(r.custody.get(&id_a).is_some(), "id_a must stay kept for waiting proposer");

    r.handle(Timestamp(5), from_peer(2, 0, Body::Data { id: id_b, bytes: bytes_b })).unwrap();
    r.poll_actions(&mut out);
    out.clear();
    assert!(!r.proposers[&Slot(0)].is_waiting_content());
    assert!(r.custody.get(&id_a).is_some());

    let Disseminated::Remote { piece: _, id: own_id, .. } = r.custody.disseminate(
        r.me,
        r.incarnation,
        alloc::vec![Item {
            entry: Entry {
                origin: r.me,
                incarnation: r.incarnation,
                id: ProposalId(77),
                payload: Bytes::from(alloc::vec![7u8; 70]),
            },
            kind: Kind::App,
        }],
        64,
    ) else {
        panic!("expected remote batch");
    };
    assert!(r.custody.get(&own_id).is_some());
    assert_eq!(r.custody.check_fetch_slots(), Ok(()));
    r.custody.fence();
    assert!(r.custody.active_waiter_slot(id_a).is_none());
}
