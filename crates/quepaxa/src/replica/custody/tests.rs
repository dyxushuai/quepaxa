//! Direct unit tests on [`Custody`]'s seam plus end-to-end waiter retention,
//! compaction, and fencing checks.

use alloc::vec::Vec;
use bytes::Bytes;

use super::fetch::FetchPhase;
use super::fetch::{FetchTiming, ForwardStage};
use super::{Custody, Disseminated, FetchServe, ForwardTarget};
use crate::api::{Action, Config, Input};
use crate::batch::{self, DataId, Entry, Item, Kind, Piece, Ref};
use crate::codec::Body;
use crate::content::Store;
use crate::crc::crc32c;
use crate::dedup::Dedup;
use crate::proposal::{Proposal, ValueKey};
use crate::replica::Replica;
use crate::replica::tests::{data_id, from_peer, msg_for};
use crate::types::{MAX_SLOT, MAX_STEP, NodeId, ProposalId, Slot, Timestamp};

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
    let wakeups = custody.on_data(id_b, bytes_b, None, &dedup).unwrap();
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
    assert!(custody.park_request(Slot(4), NodeId(1), 1, 6, p_old.clone(), |_| false));
    let _ = custody.fetch_refs_after(Slot(4), NodeId(1), &[ref_p1], 0, timing, ring_of);
    assert!(!custody.park_request(Slot(4), NodeId(1), 1, 4, p_old, |_| false));
    assert!(custody.park_request(Slot(4), NodeId(1), 1, 8, p_new, |_| false));
    let _ = custody.fetch_refs_after(Slot(4), NodeId(1), &[ref_p2], 0, timing, ring_of);
    assert_eq!(custody.active_waiter_slot(id_p1), None);
    assert_eq!(custody.active_waiter_slot(id_p2), Some(Slot(4)));
    let w2 = custody.on_data(id_p2, bytes_p2, None, &dedup).unwrap();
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
    let mut r = Replica::bootstrap(c, Timestamp(0)).unwrap();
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

    r.park_request(Slot(3), NodeId(2), 1, 4, prop_ab.clone(), &[ref_a, ref_b]);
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
        req_incarnation: 1,
        req_step: 4,
        step: 5,
        first: Some(crate::codec::WireProposal {
            priority: 9,
            key: prop_ab.key,
            value: Some(prop_ab.value.clone()),
        }),
        prev_agg: None,
    };
    r.handle(Timestamp(3), msg_for(&r, 2, reply)).unwrap();
    r.poll_actions(&mut out);
    out.clear();
    assert_eq!(r.custody.active_waiter_slot(id_a), Some(Slot(0)));
    assert_eq!(r.custody.active_waiter_slot(other_id), None);

    r.handle(Timestamp(4), msg_for(&r, 2, Body::Data { id: id_a, bytes: bytes_a })).unwrap();
    r.poll_actions(&mut out);
    out.clear();
    assert!(r.proposers[&Slot(0)].is_waiting_content());
    assert!(r.custody.get(&id_a).is_some(), "id_a must stay kept for waiting proposer");

    r.handle(Timestamp(5), msg_for(&r, 2, Body::Data { id: id_b, bytes: bytes_b })).unwrap();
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

#[test]
fn custody_missing_hint_ready_own_release_and_internal_retention() {
    let mut custody = Custody::new(Store::new(64));
    let (id_m, bytes_m, ref_m) = mk_chunk(2, 30, 0x61);
    let (id_p, bytes_p, ref_p) = mk_chunk(2, 31, 0x62);
    let (id_f, bytes_f, ref_f) = mk_chunk(2, 32, 0x63);
    let (id_w, bytes_w, ref_w) = mk_chunk(2, 33, 0x64);
    let (id_other, bytes_other, ref_other) = mk_chunk(2, 34, 0x65);
    let val_m = batch::encode_pieces(&[Piece::Ref(ref_m)]);
    let prop_p = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 31 },
        value: batch::encode_pieces(&[Piece::Ref(ref_p)]),
    };

    // 1. Empty / missing / mismatched / decided_hint / slot_ready guards.
    assert!(!custody.has_unready_log());
    assert!(!custody.is_missing_slot(Slot(5)));
    assert_eq!(custody.decided_hint(Slot(5)), None);
    assert!(!custody.slot_ready(&val_m));

    custody.note_missing_slot(Slot(5), Some(NodeId(2)), alloc::vec![ref_m]);
    assert!(custody.is_missing_slot(Slot(5)));
    assert!(!custody.is_missing_slot(Slot(6)));
    assert_eq!(custody.decided_hint(Slot(5)), Some(NodeId(2)));

    // Staged in memory with valid CRC, but not yet pinned/written -> slot_ready must stay false.
    custody.stage_entry_batch(id_m, bytes_m.clone(), ref_m.crc);
    assert!(!custody.slot_ready(&val_m));
    assert!(custody.pin_and_take_unwritten(&[ref_m], Slot(5)).is_ok());
    assert!(custody.slot_ready(&val_m));

    // evict_mismatched_refs evicts wrong unpinned bytes under a ref's DataId so re-fetch can replace them.
    let bad_id = data_id(2, 99);
    let bad_bytes = Bytes::from_static(b"wrong-unpinned");
    assert!(custody.insert_test_batch(bad_id, bad_bytes.clone()));
    let bad_ref = Ref { id: bad_id, len: bad_bytes.len() as u32, crc: crc32c(&bad_bytes) ^ 0xDEAD_BEEF };
    assert_eq!(custody.evict_mismatched_refs(&[bad_ref]), alloc::vec![bad_ref]);
    assert_eq!(custody.get(&bad_id), None);

    // 2. release_committed_own retains uncommitted own batches and frees committed ones.
    let e_keep = Entry {
        origin: NodeId(0),
        incarnation: 1,
        id: ProposalId(1),
        payload: Bytes::from(alloc::vec![1; 70]),
    };
    let e_done = Entry {
        origin: NodeId(0),
        incarnation: 1,
        id: ProposalId(2),
        payload: Bytes::from(alloc::vec![2; 70]),
    };
    let Disseminated::Remote { id: own_keep, .. } =
        custody.disseminate(NodeId(0), 1, alloc::vec![Item { entry: e_keep, kind: Kind::App }], 64)
    else {
        panic!("expected remote own_keep");
    };
    let Disseminated::Remote { id: own_done, .. } =
        custody.disseminate(NodeId(0), 1, alloc::vec![Item { entry: e_done, kind: Kind::App }], 64)
    else {
        panic!("expected remote own_done");
    };
    let mut dedup = Dedup::default();
    assert!(dedup.first_time(NodeId(0), 1, ProposalId(2)));
    custody.release_committed_own(&dedup, |_| false);
    assert!(custody.get(&own_keep).is_some());
    assert!(custody.get(&own_done).is_none());

    // 3. Each remaining internal holder in kept_internally retains only its referenced id on reconcile_refs.
    custody.stage_entry_batch(id_other, bytes_other.clone(), ref_other.crc);
    custody.stage_entry_batch(id_f, bytes_f, ref_f.crc);
    let _ = custody.stage_forward(
        NodeId(1),
        9,
        ForwardTarget::Pending,
        alloc::vec![Piece::Ref(ref_f)],
        8,
        FetchTiming { now: Timestamp(10), interval: 20, hedge_max: 80 },
    );
    custody.reconcile_refs([id_f, id_other], |_| false);
    assert!(custody.get(&id_f).is_some(), "pending_forwards retains id_f");
    assert!(custody.get(&id_other).is_none(), "unrelated batch must be released");

    custody.stage_entry_batch(id_p, bytes_p, ref_p.crc);
    custody.stage_entry_batch(id_other, bytes_other.clone(), ref_other.crc);
    assert!(custody.park_request(Slot(9), NodeId(1), 1, 4, prop_p, |_| false));
    custody.reconcile_refs([id_p, id_other], |_| false);
    assert!(custody.get(&id_p).is_some(), "parked retains id_p");
    assert!(custody.get(&id_other).is_none(), "unrelated batch must be released");

    custody.stage_entry_batch(id_w, bytes_w, ref_w.crc);
    custody.stage_entry_batch(id_other, bytes_other, ref_other.crc);
    assert!(custody.pin_for_proposer(Slot(10), &[ref_w, ref_m], |_| false).unwrap().is_empty());
    // Wait: id_w is pinned by Slot(10); stage a missing-partner waiting_proposers entry for id_w.
    let (_id_miss, _bytes_miss, ref_miss) = mk_chunk(2, 35, 0x66);
    assert_eq!(custody.pin_for_proposer(Slot(11), &[ref_w, ref_miss], |_| false), Ok(alloc::vec![ref_miss]));
    custody.reconcile_refs([id_w, id_other], |_| false);
    assert!(custody.get(&id_w).is_some(), "waiting_proposers retains id_w");
    assert!(custody.get(&id_other).is_none(), "unrelated batch must be released");

    custody.fence();
    custody.drop_proposer(Slot(11), |_| false);
    custody.reconcile_refs([id_f, id_p], |_| false);
    assert!(custody.get(&id_f).is_none());
    assert!(custody.get(&id_p).is_none());
}

#[test]
fn on_request_counts_each_rejected_classification_and_mismatch_once() {
    let cfg = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [9; 32]);
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    for a in out.drain(..) {
        if let Action::Persist { id, .. } = a {
            r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
        }
    }

    let (_, bytes_a, ref_a) = mk_chunk(2, 40, 0x71);
    let bad_step = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 40 },
        value: Bytes::from_static(b"\0\0\0\0"),
    };
    let bad_ref = Ref { id: ref_a.id, len: ref_a.len + 1, crc: ref_a.crc };
    let bad_ref_prop = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 41 },
        value: batch::encode_pieces(&[Piece::Ref(bad_ref)]),
    };

    assert_eq!(r.metrics().messages_rejected, 0);
    r.handle(
        Timestamp(2),
        from_peer(
            2,
            0,
            Body::RecordRequest { slot: Slot(0), step: MAX_STEP + 1, proposal: bad_step.clone() },
        ),
    )
    .unwrap();
    assert_eq!(r.metrics().messages_rejected, 1);
    r.handle(
        Timestamp(3),
        from_peer(2, 0, Body::RecordRequest { slot: Slot(0), step: MAX_STEP + 1, proposal: bad_step }),
    )
    .unwrap();
    assert_eq!(r.metrics().messages_rejected, 2);

    r.handle(Timestamp(4), from_peer(2, 0, Body::Data { id: ref_a.id, bytes: bytes_a })).unwrap();
    assert!(r.custody.keep_test_batch(ref_a.id));
    assert_eq!(r.metrics().messages_rejected, 2);
    r.handle(
        Timestamp(5),
        from_peer(2, 0, Body::RecordRequest { slot: Slot(0), step: 4, proposal: bad_ref_prop.clone() }),
    )
    .unwrap();
    assert_eq!(r.metrics().messages_rejected, 3);
    r.handle(
        Timestamp(6),
        from_peer(2, 0, Body::RecordRequest { slot: Slot(0), step: 4, proposal: bad_ref_prop }),
    )
    .unwrap();
    assert_eq!(r.metrics().messages_rejected, 4);
}

#[test]
fn custody_has_unready_log_park_step_boundary_and_partial_wake() {
    let mut c = Custody::new(Store::new(4096));
    assert!(!c.has_unready_log());

    let (id1, bytes1, ref1) = mk_chunk(0, 101, 0x01);
    let (id2, bytes2, ref2) = mk_chunk(0, 102, 0x02);
    let (id3, bytes3, _ref3) = mk_chunk(0, 103, 0x03);
    let (id4, bytes4, ref4) = mk_chunk(0, 104, 0x04);

    c.note_missing_slot(Slot(1), Some(NodeId(1)), alloc::vec![ref1]);
    assert!(c.has_unready_log());
    c.raise_floor(2, |_| true, &Dedup::default(), |_| false);
    assert!(!c.has_unready_log());

    let prop_with = |seq: u64, refs: &[Ref]| Proposal {
        priority: 1,
        key: ValueKey { origin: NodeId(0), incarnation: 1, seq },
        value: batch::encode_pieces(&refs.iter().copied().map(Piece::Ref).collect::<Vec<_>>()),
    };
    let p_a = prop_with(10, &[ref1, ref2]);
    let p_b = prop_with(11, &[ref1, ref2]);
    assert!(c.park_request(Slot(10), NodeId(1), 1, 2, p_a, |_| false));
    assert!(!c.park_request(Slot(10), NodeId(1), 1, 1, p_b.clone(), |_| false));
    assert!(c.park_request(Slot(10), NodeId(1), 1, 2, p_b.clone(), |_| false));
    assert_eq!(c.parked_value(Slot(10), p_b.key), Some(&p_b.value));

    assert!(c.on_data(id4, bytes4, None, &Dedup::default()).unwrap().ready_parked.is_empty());
    let p_cached = prop_with(12, &[ref4]);
    assert!(c.park_request(Slot(11), NodeId(2), 1, 1, p_cached, |_| false));
    assert_eq!(c.pin_for_proposer(Slot(12), &[ref1, ref2], |_| false).unwrap().len(), 2);

    // Partial ref id1 alone must not wake Slot(10)/Slot(12), and unrelated id3 must not wake Slot(11).
    let w1 = c.on_data(id1, bytes1, None, &Dedup::default()).unwrap();
    assert!(w1.ready_parked.is_empty());
    assert!(w1.ready_proposers.is_empty());
    let w3 = c.on_data(id3, bytes3, None, &Dedup::default()).unwrap();
    assert!(w3.ready_parked.is_empty());
    assert!(w3.ready_proposers.is_empty());

    let w2 = c.on_data(id2, bytes2, None, &Dedup::default()).unwrap();
    assert_eq!(w2.ready_parked.len(), 1);
    assert_eq!(w2.ready_parked[0].0, Slot(10));
    assert_eq!(w2.ready_proposers, alloc::vec![Slot(12)]);
}

#[test]
fn custody_has_pending_work_checks_every_branch_independently() {
    let mut c = Custody::new(Store::new(1024));
    assert!(!c.has_pending_work());
    let (_id1, _bytes1, ref1) = mk_chunk(0, 201, 0x11);

    c.note_missing_slot(Slot(1), Some(NodeId(1)), alloc::vec![ref1]);
    assert!(c.has_pending_work());

    let mut c_fetch = Custody::new(Store::new(1024));
    let timing = FetchTiming { now: Timestamp(10), interval: 50, hedge_max: 200 };
    let _ = c_fetch.fetch_refs_after(Slot(1), NodeId(1), &[ref1], 0, timing, ring_of);
    assert!(c_fetch.has_pending_work());

    let mut c_fwd = Custody::new(Store::new(1024));
    c_fwd.pending_forwards.push(super::PendingForward {
        from: NodeId(1),
        seq: 1,
        target: ForwardTarget::Pending,
        pieces: alloc::vec![Piece::Ref(ref1)],
        expires_at: Timestamp(100),
    });
    assert!(c_fwd.has_pending_work());

    let mut c_park = Custody::new(Store::new(1024));
    let prop = Proposal {
        priority: 1,
        key: ValueKey { origin: NodeId(0), incarnation: 1, seq: 202 },
        value: batch::encode_pieces(&[Piece::Ref(ref1)]),
    };
    assert!(c_park.park_request(Slot(5), NodeId(1), 1, 1, prop, |_| false));
    assert!(c_park.has_pending_work());
}
