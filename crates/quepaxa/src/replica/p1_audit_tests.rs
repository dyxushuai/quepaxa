//! P1 audit regression tests for `quepaxa` core (Core-H1, Core-H2, Core-M1..M5, Core-L1/L2).

use alloc::vec::Vec;
use bytes::Bytes;

use super::Replica;
use super::custody::ForwardTarget;
use super::tests::data_id;
use crate::api::{Action, Config, Input, Outbound};
use crate::batch::{self, DataId, Entry, Item, Kind, Piece, Ref};
use crate::codec::{Body, DecodeError, Envelope, Message, Packet, WireCtx};
use crate::content::Store;
use crate::crc::crc32c;
use crate::dedup::Dedup;
use crate::frame::Frame;
use crate::proposal::{Proposal, ValueKey};
use crate::replica::watch::StepAside;
use crate::schedule::{MAX_MEMBERS, encode_change};
use crate::types::{MAX_NEXT_SLOT, NodeId, ProposalId, Slot, Timestamp};

fn cfg_of(id: u32, members: &[u32]) -> Config {
    Config::new([7; 16], NodeId(id), members.iter().copied().map(NodeId).collect(), [id as u8 + 1; 32])
}

fn live_replica(id: u32, members: &[u32]) -> Replica {
    let mut r = Replica::bootstrap(cfg_of(id, members), Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    for a in out {
        if let Action::Persist { id: pid, .. } = a {
            r.handle(Timestamp(1), Input::Persisted(pid)).unwrap();
        }
    }
    r.poll_actions(&mut Vec::new());
    r
}

fn pkt(r: &Replica, from: u32, commit_index: u64, body: Body) -> Input {
    let env = Envelope {
        cluster_id: r.wire_cluster_id(),
        from: NodeId(from),
        to: r.id(),
        commit_index,
        from_incarnation: 1,
        broadcast: false,
    };
    Input::Message(Message { env, body }.encode())
}

fn sent(out: &[Action]) -> Vec<&Outbound> {
    out.iter()
        .filter_map(|a| match a {
            Action::Send(o) => Some(o),
            _ => None,
        })
        .collect()
}

fn decode_bodies(frame: &Frame, wire: &WireCtx) -> Vec<Body> {
    Packet::decode(&frame.to_bytes(), wire).map(|p| p.bodies).unwrap_or_default()
}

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

#[test]
fn core_h1_accepts_data_after_schedule_prune_via_applied_or_active_fetch() {
    let mut r = live_replica(1, &[0, 1, 2]);
    let (id, bytes, rf) = mk_chunk(0, 1, 0xAB);
    let prop = Proposal {
        priority: 1,
        key: ValueKey { origin: NodeId(0), incarnation: 1, seq: 1 },
        value: batch::encode_pieces(&[Piece::Ref(rf)]),
    };

    r.learn(Slot(0), prop, false, Some(NodeId(2)), false);
    r.poll_actions(&mut Vec::new());
    assert!(r.custody.has_fetch(id));

    let reconfig_1 = Proposal {
        priority: 1,
        key: ValueKey { origin: NodeId(1), incarnation: 1, seq: 1 },
        value: batch::encode(&[Item {
            entry: Entry {
                origin: NodeId(1),
                incarnation: 1,
                id: ProposalId(100),
                payload: encode_change(0, &[NodeId(1), NodeId(2), NodeId(3)]),
            },
            kind: Kind::Reconfigure,
        }]),
    };
    r.learn(Slot(1), reconfig_1, false, Some(NodeId(2)), false);
    for s in 2..=66 {
        let noop = Proposal {
            priority: 1,
            key: ValueKey { origin: NodeId(1), incarnation: 1, seq: s },
            value: batch::encode(&[]),
        };
        r.learn(Slot(s), noop, false, Some(NodeId(2)), false);
    }
    let reconfig_2 = Proposal {
        priority: 1,
        key: ValueKey { origin: NodeId(1), incarnation: 1, seq: 200 },
        value: batch::encode(&[Item {
            entry: Entry {
                origin: NodeId(1),
                incarnation: 1,
                id: ProposalId(200),
                payload: encode_change(1, &[NodeId(1), NodeId(2), NodeId(4)]),
            },
            kind: Kind::Reconfigure,
        }]),
    };
    r.learn(Slot(67), reconfig_2, false, Some(NodeId(2)), false);
    r.poll_actions(&mut Vec::new());

    assert!(!r.log_state.schedule().knows(NodeId(0)));
    assert!(r.is_known_sender(NodeId(0)));
    r.handle(Timestamp(10), pkt(&r, 2, 0, Body::Data { id, bytes })).unwrap();
    assert!(r.log_state.held() > 0);
}

#[test]
fn core_h1_init_evicts_mismatched_refs_and_fetches_missing_decided() {
    let mut r = live_replica(1, &[0, 1, 2]);
    let (id, bytes, rf) = mk_chunk(0, 5, 0xCD);
    r.custody.insert_test_batch(id, Bytes::from_static(b"stale-bad"));
    r.custody.note_missing_slot(Slot(0), Some(NodeId(2)), alloc::vec![rf]);
    let missing = r.custody.evict_mismatched_refs(&[rf]);
    assert_eq!(missing, alloc::vec![rf]);
    r.fetch_refs(Slot(0), NodeId(0), &missing);
    r.poll_actions(&mut Vec::new());
    assert!(r.custody.has_fetch(id));
    r.handle(Timestamp(5), pkt(&r, 2, 0, Body::Data { id, bytes })).unwrap();
    assert!(!r.custody.has_fetch(id));
}

#[test]
fn core_h2_on_request_and_seen_and_stalled_enforce_slot_membership() {
    let mut voter = live_replica(0, &[0, 1, 2]);
    let prop = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(3), incarnation: 1, seq: 1 },
        value: batch::encode(&[]),
    };
    let rejected_before = voter.metrics().messages_rejected;
    let m1 = pkt(&voter, 3, 0, Body::RecordRequest { slot: Slot(0), step: 4, proposal: prop.clone() });
    voter.handle(Timestamp(5), m1).unwrap();
    let mut out = Vec::new();
    voter.poll_actions(&mut out);
    assert_eq!(voter.metrics().messages_rejected, rejected_before + 1);
    assert!(sent(&out).is_empty());

    let mut obs = live_replica(3, &[0, 1, 2]);
    let m2 = pkt(&obs, 0, 10, Body::RecordRequest { slot: Slot(0), step: 4, proposal: prop });
    obs.handle(Timestamp(6), m2).unwrap();
    out.clear();
    obs.poll_actions(&mut out);
    assert_eq!(obs.metrics().messages_rejected, 1);
    assert!(obs.seen.is_empty());

    obs.read_barrier(Timestamp(7)).unwrap();
    obs.poll_actions(&mut out);
    let m3 = pkt(&obs, 0, 0, Body::ReadReply { incarnation: obs.incarnation, round: 0, high: Slot(5) });
    obs.handle(Timestamp(8), m3).unwrap();
    assert!(obs.seen.is_empty());

    obs.seen.insert(Slot(0), Timestamp(8));
    obs.handle_timeout(Timestamp(10_000_000_000)).unwrap();
    out.clear();
    obs.poll_actions(&mut out);
    assert!(obs.proposers.is_empty());
}

#[test]
fn core_m1_send_fetch_batches_chunks_ids_by_max_message_bytes() {
    let mut cfg = cfg_of(0, &[0, 1, 2]);
    cfg.max_batch_bytes = 64;
    cfg.inline_batch_bytes = 64;
    cfg.max_message_bytes = 1152;
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    for a in out.drain(..) {
        if let Action::Persist { id, .. } = a {
            r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
        }
    }
    r.poll_actions(&mut out);
    out.clear();

    let missing: Vec<Ref> =
        (0..120u64).map(|seq| Ref { id: data_id(1, seq), len: 100, crc: seq as u32 }).collect();
    r.fetch_refs(Slot(0), NodeId(1), &missing);
    r.poll_actions(&mut out);
    let wire = r.wire;
    let fetch_frames: Vec<_> = sent(&out)
        .into_iter()
        .filter(|o| decode_bodies(&o.frame, &wire).iter().any(|b| matches!(b, Body::Fetch { .. })))
        .collect();
    assert!(fetch_frames.len() >= 3, "120 ids must split into multiple Fetch packets");
    for f in fetch_frames {
        assert!(f.frame.len() <= 1152, "Fetch packet {} > 1152", f.frame.len());
    }
}

#[test]
fn core_m2_deliver_data_reevaluates_forward_target_on_wakeup() {
    let mut follower = live_replica(1, &[0, 1, 2]);
    let (id, bytes, rf) = mk_chunk(2, 9, 0x5A);
    let batch = batch::encode_pieces(&[Piece::Ref(rf)]);
    assert!(!follower.forward_to_pending(NodeId(2)));
    let fwd = pkt(&follower, 2, 0, Body::Forward { seq: 1, batch });
    follower.handle(Timestamp(5), fwd).unwrap();
    follower.poll_actions(&mut Vec::new());

    follower.watch.seed_suspect(NodeId(0), Timestamp(6));
    assert!(follower.forward_to_pending(NodeId(2)));
    let data = pkt(&follower, 2, 0, Body::Data { id, bytes });
    follower.handle(Timestamp(7), data).unwrap();
    assert!(
        !follower.entries.has_relayed(),
        "woken forward must re-evaluate forward_to_pending and enter pending, not stale Relayed"
    );
}

#[test]
fn core_m3_rejects_zero_byte_data_at_codec_custody_and_store() {
    let env = Envelope {
        cluster_id: [7; 16],
        from: NodeId(1),
        to: NodeId(0),
        commit_index: 0,
        from_incarnation: 1,
        broadcast: false,
    };
    let wire = Message { env, body: Body::Data { id: data_id(1, 0), bytes: Bytes::new() } }.encode();
    let ctx = WireCtx { cluster_id: [7; 16], max_message_bytes: 4096, max_value_bytes: 2048 };
    assert_eq!(Message::decode(&wire, &ctx), Err(DecodeError::BadTag));

    let mut store = Store::new(1024);
    assert!(!store.insert_with_crc(data_id(1, 1), Bytes::new(), crc32c(b"")));
    assert!(!store.insert_kept_with_crc(data_id(1, 2), Bytes::new(), crc32c(b"")));

    let mut r = live_replica(0, &[0, 1, 2]);
    let before = r.metrics().messages_rejected;
    let empty_data = pkt(&r, 1, 0, Body::Data { id: data_id(1, 3), bytes: Bytes::new() });
    r.handle(Timestamp(2), empty_data).unwrap();
    assert_eq!(r.metrics().messages_rejected, before + 1);
}

#[test]
fn core_m4_bounds_pending_forwards_serve_fetch_parked_and_peer_acks() {
    let mut cfg = cfg_of(0, &[0, 1, 2]);
    cfg.max_outstanding_proposals = 100;
    cfg.max_batch_bytes = 256;
    cfg.inline_batch_bytes = 128;
    cfg.max_message_bytes = 1536;
    cfg.content_cache_bytes = Some(16 * 1024);
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    for a in out.drain(..) {
        if let Action::Persist { id, .. } = a {
            r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
        }
    }
    r.poll_actions(&mut out);

    // 1. pending_forwards bytes cap (`forward_bytes_cap` = 16 * 256 = 4096).
    for seq in 0..30u64 {
        let rf = Ref { id: data_id(2, seq), len: 500, crc: seq as u32 };
        r.stage_forward(NodeId(1), seq, ForwardTarget::Pending, alloc::vec![Piece::Ref(rf)], &[rf]);
    }
    r.poll_actions(&mut out);
    assert!(
        r.metrics().fetches <= 10,
        "staged forwards must be byte-capped: fetches={}",
        r.metrics().fetches
    );

    // 2. serve_fetch_capped: dedup, byte cap (`4 * max_message_bytes` = 6144), checked-only compacted.
    let (id1, bytes1, _) = mk_chunk(2, 50, 0x11);
    let e3 = Entry {
        origin: NodeId(2),
        incarnation: 1,
        id: ProposalId(51),
        payload: Bytes::from(alloc::vec![0x22; 200]),
    };
    let bytes3 = batch::encode(&[Item { entry: e3, kind: Kind::App }]);
    for seq in 60..95u64 {
        assert!(r.custody.insert_test_batch(data_id(2, seq), bytes3.clone()));
    }
    assert!(r.custody.insert_test_batch(id1, bytes1));
    out.clear();
    let mut ids = alloc::vec![id1, id1];
    ids.extend((60..95u64).map(|s| data_id(2, s)));
    ids.push(data_id(2, 999));
    let fetch = pkt(&r, 1, 0, Body::Fetch { slot: Slot(0), ids });
    r.handle(Timestamp(5), fetch).unwrap();
    r.poll_actions(&mut out);
    let wire = r.wire;
    let data_count: usize = sent(&out)
        .iter()
        .flat_map(|o| decode_bodies(&o.frame, &wire))
        .filter(|b| matches!(b, Body::Data { .. }))
        .count();
    let compacted_count: usize = sent(&out)
        .iter()
        .flat_map(|o| decode_bodies(&o.frame, &wire))
        .filter(|b| matches!(b, Body::Compacted { .. }))
        .count();
    assert!((1..=28).contains(&data_count), "dedup + byte cap bounded Data replies: {data_count}");
    assert_eq!(compacted_count, 0, "unchecked missing id past cap must not trigger Compacted");

    // 3. parked cap (`(4 * window * members).max(64)`).
    let mut cfg_park = cfg_of(0, &[0, 1, 2]);
    cfg_park.max_in_flight_slots = 1;
    let mut r_park = Replica::bootstrap(cfg_park, Timestamp(0)).unwrap();
    let mut p_out = Vec::new();
    r_park.poll_actions(&mut p_out);
    for a in p_out.drain(..) {
        if let Action::Persist { id, .. } = a {
            r_park.handle(Timestamp(1), Input::Persisted(id)).unwrap();
        }
    }
    r_park.poll_actions(&mut p_out);
    let (_, _, rf_miss) = mk_chunk(2, 70, 0x33);
    let park_prop = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 70 },
        value: batch::encode_pieces(&[Piece::Ref(rf_miss)]),
    };
    for s in 0..4u64 {
        for from in 0..20u32 {
            r_park.park_request(Slot(s), NodeId(from), 1, 4, park_prop.clone(), &[rf_miss]);
        }
    }
    assert_eq!(r_park.metrics().parked_requests, 64, "parked must enforce max_parked=64");

    // 4. Watch::ack_forward_capped bounds seqs and unknown senders up to MAX_MEMBERS.
    let known = |id: NodeId| id.0 < 3;
    let _ =
        r_park.watch.ack_forward_capped(NodeId(1), Some(0), Timestamp(0), 100, StepAside::Active, 2, known);
    assert_eq!(
        r_park.watch.ack_forward_capped(NodeId(1), Some(1), Timestamp(10), 100, StepAside::Active, 2, known),
        None
    );
    assert_eq!(
        r_park.watch.ack_forward_capped(NodeId(1), Some(2), Timestamp(20), 100, StepAside::Active, 2, known),
        None
    );
    assert_eq!(
        r_park.watch.ack_forward_capped(NodeId(1), Some(3), Timestamp(30), 100, StepAside::Active, 2, known),
        None
    );
    let flushed = r_park
        .watch
        .ack_forward_capped(NodeId(1), Some(4), Timestamp(150), 100, StepAside::Active, 2, known)
        .unwrap();
    assert_eq!(flushed, alloc::vec![1, 2]);

    for raw in 10..(10 + MAX_MEMBERS as u32) {
        let _ = r_park.watch.ack_forward_capped(
            NodeId(raw),
            Some(1),
            Timestamp(u64::from(raw)),
            100,
            StepAside::Active,
            2,
            known,
        );
    }
    assert!(
        r_park
            .watch
            .ack_forward_capped(NodeId(9999), Some(1), Timestamp(5000), 100, StepAside::Active, 2, known)
            .is_some()
    );
    assert!(
        r_park
            .watch
            .ack_forward_capped(NodeId(2), Some(1), Timestamp(5001), 100, StepAside::Active, 2, known)
            .is_some()
    );
}

#[test]
fn core_m4_evict_mismatched_preserves_pinned_and_evicts_unpinned_across_rules() {
    let mut s = Store::new(1024);
    let id = data_id(1, 0);
    let bytes = Bytes::from_static(b"pinned-data");
    let rf = Ref { id, len: bytes.len() as u32, crc: crc32c(&bytes) };
    assert!(s.insert(id, bytes.clone()));
    assert_eq!(s.pin(rf, Slot(0)), Ok(()));
    assert!(!s.evict_mismatched(id), "pinned entry must NEVER be evicted");
    assert_eq!(s.get(&id), Some(&bytes));

    let mut r = live_replica(0, &[0, 1, 2]);
    let (bid, _, brf) = mk_chunk(2, 50, 0x77);
    r.custody.insert_test_batch(bid, Bytes::from_static(b"stale-unpinned"));
    let req_prop = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 50 },
        value: batch::encode_pieces(&[Piece::Ref(brf)]),
    };
    let req = pkt(&r, 2, 0, Body::RecordRequest { slot: Slot(0), step: 4, proposal: req_prop });
    r.handle(Timestamp(10), req).unwrap();
    r.poll_actions(&mut Vec::new());
    assert_eq!(r.metrics().messages_rejected, 0);
    assert_eq!(r.metrics().parked_requests, 1);
    assert!(r.custody.has_fetch(bid));

    let (fid, _, frf) = mk_chunk(2, 51, 0x88);
    r.custody.insert_test_batch(fid, Bytes::from_static(b"stale-fwd"));
    let fwd_batch = batch::encode_pieces(&[Piece::Ref(frf)]);
    let fwd = pkt(&r, 1, 0, Body::Forward { seq: 1, batch: fwd_batch });
    r.handle(Timestamp(11), fwd).unwrap();
    r.poll_actions(&mut Vec::new());
    assert_eq!(r.metrics().messages_rejected, 0);
    assert!(r.custody.has_fetch(fid));
}

#[test]
fn core_m5_l1_l2_incarnation_prune_step_lt_4_read_bound_and_step_aside() {
    let mut r = live_replica(0, &[0, 1, 2]);
    r.peer_incarnations.get_or_insert_with(Default::default).0.insert(NodeId(99), 7);
    let p0 = Proposal {
        priority: 0,
        key: ValueKey { origin: NodeId(0), incarnation: 1, seq: 0 },
        value: batch::encode(&[]),
    };
    r.learn(Slot(0), p0, false, None, false);
    r.poll_actions(&mut Vec::new());
    assert!(r.peer_incarnations.as_ref().unwrap().0.contains_key(&NodeId(99)));
    assert!(r.compact(Timestamp(5), Slot(0), r.core_state()).is_ok());
    assert!(!r.peer_incarnations.as_ref().unwrap().0.contains_key(&NodeId(99)));

    assert!(r.log_state.classify_request(Slot(1), 3, 4).is_err());

    let before = r.metrics().messages_rejected;
    r.on_read_reply(NodeId(1), r.incarnation, 0, Slot(MAX_NEXT_SLOT + 1));
    assert_eq!(r.metrics().messages_rejected, before + 1);

    let mut entries = super::entries::Entries::new(NodeId(0), 2);
    let pid = ProposalId(1);
    let own_item = Item {
        entry: Entry { origin: NodeId(0), incarnation: 2, id: pid, payload: Bytes::from_static(b"cur") },
        kind: Kind::App,
    };
    let old_item = Item {
        entry: Entry { origin: NodeId(0), incarnation: 1, id: pid, payload: Bytes::from_static(b"old") },
        kind: Kind::App,
    };
    entries.submit(Timestamp(1), own_item);
    assert!(entries.received_capped(alloc::vec![Piece::Entry(old_item)], false, 16, 4096, Timestamp(2)));
    let _ =
        entries
            .cut(false, crate::schedule::BatchKind::Normal, 4096, Timestamp(3), &Dedup::default(), |_| false);
    entries.step_aside(&Dedup::default());
    let left = entries.resolved(pid).unwrap();
    assert!(!left.own.hedged);
}
