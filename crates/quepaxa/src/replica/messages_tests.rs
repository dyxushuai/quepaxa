//! Unit tests for Wave 2 Wire v4, zero-copy broadcast, Gate-safe coalescing, and cluster_id checks.

use bytes::Bytes;

use super::*;
use crate::api::{Config, Input, Outbound};
use crate::codec::{Body, Envelope, FLAG_BROADCAST, Message, Packet, WIRE_VERSION};
use crate::core_state::CoreState;
use crate::durable::Record;
use crate::peek_header;
use crate::schedule::Schedule;

fn started_replica(id: u32, members: &[u32]) -> Replica {
    let m: Vec<NodeId> = members.iter().copied().map(NodeId).collect();
    let cfg = Config::new([3; 16], NodeId(id), m, [id as u8 + 1; 32]);
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    let PersistId(pid) =
        out.iter().find_map(|a| if let Action::Persist { id, .. } = a { Some(*id) } else { None }).unwrap();
    r.handle(Timestamp(0), Input::Persisted(PersistId(pid))).unwrap();
    out.clear();
    r.poll_actions(&mut out);
    r
}

#[test]
fn broadcast_shares_frame_zero_copy_and_delivers_locally() {
    let mut r = started_replica(0, &[0, 1, 2]);
    let payload = Bytes::from(alloc::vec![0xAB; 4096]);
    r.broadcast(
        [NodeId(0), NodeId(1), NodeId(2)],
        Body::Data {
            id: crate::batch::DataId { origin: NodeId(0), incarnation: 1, seq: 7 },
            bytes: payload.clone(),
        },
    );
    assert_eq!(r.inbox.len(), 1);
    assert_eq!(r.inbox[0].0, NodeId(0));

    let mut out = Vec::new();
    r.poll_actions(&mut out);
    let sends: Vec<Outbound> =
        out.into_iter().filter_map(|a| if let Action::Send(o) = a { Some(o) } else { None }).collect();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0].to, NodeId(1));
    assert_eq!(sends[1].to, NodeId(2));

    // O(1) zero-copy sharing of both head and tail across peers, and payload not copied.
    assert_eq!(sends[0].frame.head_bytes().as_ptr(), sends[1].frame.head_bytes().as_ptr());
    assert_eq!(sends[0].frame.tail_bytes().as_ptr(), payload.as_ptr());
    assert_eq!(sends[1].frame.tail_bytes().as_ptr(), payload.as_ptr());

    let hdr = peek_header(&sends[0].frame.to_bytes()).expect("valid Wire v4 header");
    assert_eq!(hdr.version, WIRE_VERSION);
    assert!(hdr.is_broadcast());
    assert_eq!(hdr.to, NodeId(u32::MAX));
    assert_eq!(hdr.cluster_id, r.wire_cluster_id());
}

#[test]
fn broadcast_gated_never_bypasses_gate_for_self() {
    let mut r = started_replica(0, &[0, 1, 2]);
    r.gate.write(Record::Reservation { through: Slot(10) }.encode());
    let body = Body::Decided {
        slot: Slot(0),
        priority: 1,
        key: crate::proposal::ValueKey { origin: NodeId(0), incarnation: 1, seq: 1 },
    };
    r.broadcast_gated([NodeId(0), NodeId(1), NodeId(2)], body.clone());
    assert!(r.inbox.is_empty(), "self.me must not bypass Gate while write is pending");

    r.flush();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    assert!(out.iter().all(|a| !matches!(a, Action::Send(_))));
    let Action::Persist { id, then, .. } = &out[0] else { panic!("expected Persist: {out:?}") };
    assert_eq!(then.len(), 2);
    assert_eq!(then[0].frame.head_bytes().as_ptr(), then[1].frame.head_bytes().as_ptr());

    let pid = *id;
    // A second broadcast_gated while `pid` is in flight parks in `in_flight` and delays self.me.
    r.broadcast_gated([NodeId(0), NodeId(1), NodeId(2)], Body::CatchUp { from: Slot(0) });
    assert!(r.inbox.is_empty(), "self.me must stay gated while Persist is in flight");
    r.flush();

    r.handle(Timestamp(1), Input::Persisted(pid)).unwrap();
    out.clear();
    r.poll_actions(&mut out);
    let parked_sends: Vec<Outbound> =
        out.iter().filter_map(|a| if let Action::Send(o) = a { Some(o.clone()) } else { None }).collect();
    assert!(
        parked_sends
            .iter()
            .filter(|o| {
                Packet::decode(&o.frame.to_bytes(), &r.wire)
                    .unwrap()
                    .bodies
                    .iter()
                    .any(|b| matches!(b, Body::CatchUp { .. }))
            })
            .count()
            == 2,
        "expected parked CatchUp sends to peers 1 and 2 on Persisted: {parked_sends:?}"
    );

    // When Gate is idle, broadcast_gated delivers locally and sends immediately.
    r.broadcast_gated([NodeId(0), NodeId(1)], body);
    assert_eq!(r.inbox.len(), 1);
    out.clear();
    r.poll_actions(&mut out);
    assert_eq!(out.iter().filter(|a| matches!(a, Action::Send(_))).count(), 1);
}

#[test]
fn on_message_handles_broadcast_empty_bodies_and_per_packet_accounting() {
    let mut r = started_replica(0, &[0, 1, 2]);
    let mut cfg_tuner =
        Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [1; 32]);
    cfg_tuner.tune_in_flight_slots = true;
    let mut r_tuned = Replica::bootstrap(cfg_tuner, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r_tuned.poll_actions(&mut out);
    r_tuned.handle(Timestamp(0), Input::Persisted(PersistId(0))).unwrap();
    out.clear();
    r_tuned.poll_actions(&mut out);

    // 1. FLAG_BROADCAST with wire `to != u32::MAX` is rejected.
    let bad_bcast = Message {
        env: Envelope {
            cluster_id: r.wire_cluster_id(),
            from: NodeId(1),
            to: NodeId(0),
            commit_index: 1,
            from_incarnation: 1,
            broadcast: false,
        },
        body: Body::CatchUp { from: Slot(0) },
    }
    .encode();
    let mut flipped = bad_bcast.to_vec();
    flipped[3] |= FLAG_BROADCAST;
    crate::codec::seal_wire_crc(&mut flipped, &[]);
    r.handle(Timestamp(1), Input::Message(Bytes::from(flipped))).unwrap();
    assert_eq!(r.metrics().messages_rejected, 1);

    // 2. Packet with only unknown non-critical sub-messages decodes to empty bodies and is NOT rejected.
    let mut pkt = Vec::new();
    pkt.extend_from_slice(b"QP");
    pkt.push(WIRE_VERSION);
    pkt.push(0); // flags
    pkt.extend_from_slice(&[0u8; 4]); // crc placeholder
    pkt.extend_from_slice(&r.wire_cluster_id());
    pkt.extend_from_slice(&NodeId(1).0.to_le_bytes());
    pkt.extend_from_slice(&NodeId(0).0.to_le_bytes());
    pkt.extend_from_slice(&5u64.to_le_bytes());
    pkt.extend_from_slice(&1u64.to_le_bytes()); // from_incarnation
    pkt.extend_from_slice(&1u16.to_le_bytes()); // msg_count = 1
    pkt.push(0xFE); // unknown sub_kind
    pkt.push(0x00); // non-critical
    pkt.extend_from_slice(&3u32.to_le_bytes());
    pkt.extend_from_slice(&[1, 2, 3]);
    crate::codec::seal_wire_crc(&mut pkt, &[]);
    r.handle(Timestamp(2), Input::Message(Bytes::from(pkt))).unwrap();
    assert_eq!(r.metrics().messages_rejected, 1, "unknown non-critical sub-messages must not reject");

    // 3. Unknown peer sending a multi-body packet checks `!known || request` per body.
    let mixed = Packet {
        env: Envelope {
            cluster_id: r.wire_cluster_id(),
            from: NodeId(7),
            to: NodeId(0),
            commit_index: 4,
            from_incarnation: 1,
            broadcast: false,
        },
        bodies: alloc::vec![
            Body::CatchUp { from: Slot(0) },
            Body::RecordReply {
                slot: Slot(0),
                req_incarnation: 1,
                req_step: 4,
                step: 4,
                first: None,
                prev_agg: None,
            },
        ],
    }
    .encode_frame()
    .into_bytes();
    r.handle(Timestamp(3), Input::Message(mixed)).unwrap();
    assert_eq!(r.metrics().messages_rejected, 2, "non-request body from unknown peer rejected");
    assert!(r.members().iter().all(|m| m.id != NodeId(7)));

    // 4. Known peer sending a multi-body packet invokes heard_from/watch once and tuner at most once.
    let multi = Packet {
        env: Envelope {
            cluster_id: r_tuned.wire_cluster_id(),
            from: NodeId(1),
            to: NodeId(0),
            commit_index: 9,
            from_incarnation: 1,
            broadcast: false,
        },
        bodies: alloc::vec![Body::CatchUp { from: Slot(0) }, Body::CatchUp { from: Slot(0) }],
    }
    .encode_frame()
    .into_bytes();
    r_tuned.handle(Timestamp(4), Input::Message(multi)).unwrap();
    let peer1 = r_tuned.members().into_iter().find(|m| m.id == NodeId(1)).unwrap();
    assert_eq!(peer1.committed, Some(9));
    assert_eq!(peer1.last_heard, Some(Timestamp(4)));
    assert_eq!(r_tuned.metrics().messages_rejected, 0);
}

#[test]
fn replica_flush_coalesces_contiguous_sends_but_never_across_persist() {
    let mut r = started_replica(0, &[0, 1, 2]);
    r.send(NodeId(1), Body::CatchUp { from: Slot(0) });
    r.send(NodeId(1), Body::CatchUp { from: Slot(1) });
    r.gate.write(Record::Reservation { through: Slot(5) }.encode());
    r.send_gated(NodeId(1), Body::CatchUp { from: Slot(2) });
    r.send_gated(NodeId(1), Body::CatchUp { from: Slot(3) });
    r.flush();

    let mut out = Vec::new();
    r.poll_actions(&mut out);
    assert_eq!(out.len(), 2, "expected [Send(coalesced 0..1), Persist(then: [coalesced 2..3])]: {out:?}");
    let Action::Send(s) = &out[0] else { panic!("expected Send") };
    let p0 = Packet::decode(&s.frame.to_bytes(), &r.wire).unwrap();
    assert_eq!(p0.bodies, alloc::vec![Body::CatchUp { from: Slot(0) }, Body::CatchUp { from: Slot(1) }]);

    let Action::Persist { then, .. } = &out[1] else { panic!("expected Persist") };
    assert_eq!(then.len(), 1);
    let p1 = Packet::decode(&then[0].frame.to_bytes(), &r.wire).unwrap();
    assert_eq!(p1.bodies, alloc::vec![Body::CatchUp { from: Slot(2) }, Body::CatchUp { from: Slot(3) }]);
}

#[test]
fn wire_cluster_id_and_core_state_cluster_id_are_enforced() {
    let members = alloc::vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut cfg = Config::new([9; 16], NodeId(0), members.clone(), [1; 32]);
    cfg.leader_order = alloc::vec![NodeId(2), NodeId(1), NodeId(0)];
    let r = Replica::bootstrap(cfg.clone(), Timestamp(0)).unwrap();
    assert_ne!(r.wire_cluster_id(), [9; 16]);
    assert_eq!(r.wire_cluster_id(), r.wire.cluster_id);

    // Mismatched cluster_id in install_snapshot -> Error::InvalidCoreState.
    let mut r2 = started_replica(0, &[0, 1, 2]);
    let wrong_cs = CoreState {
        cluster_id: [0xEE; 16],
        next: 1,
        leaders: members.clone(),
        schedule: Schedule::with_order(members.clone()),
        dedup: Default::default(),
    }
    .encode();
    assert_eq!(r2.install_snapshot(Timestamp(1), Slot(0), wrong_cs.clone()), Err(Error::InvalidCoreState));

    // Mismatched cluster_id in Record::Compacted during Replica::new -> Error::CorruptRecord { index }.
    let bad_compacted =
        Record::Compacted { through: Slot(0), was_member: true, core_state: wrong_cs }.encode().into_bytes();
    let cfg3 = Config::new([3; 16], NodeId(0), members, [1; 32]);
    assert_eq!(
        Replica::new(cfg3, [bad_compacted], Timestamp(0)).err(),
        Some(Error::CorruptRecord { index: 0 })
    );

    // Sanity check RecordRequest broadcast shares payload zero-copy.
    let mut r3 = started_replica(0, &[0, 1, 2]);
    let big = Bytes::from(alloc::vec![0x55; 2048]);
    r3.propose(Timestamp(1), big).unwrap();
    let mut out = Vec::new();
    r3.poll_actions(&mut out);
    let reqs: Vec<Outbound> = out
        .into_iter()
        .flat_map(|a| match a {
            Action::Send(o) => alloc::vec![o],
            Action::Persist { then, .. } => then,
            _ => alloc::vec![],
        })
        .collect();
    assert_eq!(reqs.len(), 2);
    assert!(peek_header(&reqs[0].frame.to_bytes()).unwrap().is_broadcast());
    assert_eq!(reqs[0].frame.tail_bytes().as_ptr(), reqs[1].frame.tail_bytes().as_ptr());
    assert!(!reqs[0].frame.tail().is_empty());
}

#[test]
fn on_message_rejects_trailing_bytes_bad_multi_and_handles_extended_data() {
    use crate::batch::{self, DataId, Entry, Item, Kind};
    use crate::codec::{FLAG_HAS_EXT, HEADER_LEN, seal_wire_crc};
    use crate::types::ProposalId;

    let mut r = started_replica(0, &[0, 1, 2]);
    let env = Envelope {
        cluster_id: r.wire.cluster_id,
        from: NodeId(1),
        to: NodeId(0),
        commit_index: 0,
        from_incarnation: 1,
        broadcast: false,
    };

    // Single sub-message with an extra trailing byte: r.finish() fails and increments twice.
    let base = Message { env, body: Body::CatchUp { from: Slot(0) } }.encode();
    let mut with_tail = base.to_vec();
    with_tail.push(0xAA);
    seal_wire_crc(&mut with_tail, &[]);
    let with_tail = Bytes::from(with_tail);
    r.handle(Timestamp(1), Input::Message(with_tail.clone())).unwrap();
    r.handle(Timestamp(2), Input::Message(with_tail)).unwrap();
    assert_eq!(r.metrics().messages_rejected, 2);

    // Multi-message header (msg_count = 2) with only one sub-message body: decode_multi fails twice.
    let mut bad_multi = base.to_vec();
    bad_multi[48..50].copy_from_slice(&2u16.to_le_bytes());
    seal_wire_crc(&mut bad_multi, &[]);
    let bad_multi = Bytes::from(bad_multi);
    r.handle(Timestamp(3), Input::Message(bad_multi.clone())).unwrap();
    r.handle(Timestamp(4), Input::Message(bad_multi)).unwrap();
    assert_eq!(r.metrics().messages_rejected, 4);

    // Extended single Body::Data (FLAG_HAS_EXT set): fast-path CRC uncombine must be skipped so
    // custody computes CRC over the real payload instead of slicing at the unextended offset.
    let data_bytes = batch::encode(&[Item {
        entry: Entry::new(NodeId(1), 1, ProposalId(0), Bytes::from_static(b"ext-data")),
        kind: Kind::App,
    }]);
    let data_id = DataId { origin: NodeId(1), incarnation: 1, seq: 0 };
    let plain_data = Message { env, body: Body::Data { id: data_id, bytes: data_bytes.clone() } }.encode();
    let mut ext_data = Vec::with_capacity(plain_data.len() + 4);
    ext_data.extend_from_slice(&plain_data[..HEADER_LEN]);
    ext_data[3] |= FLAG_HAS_EXT;
    ext_data.extend_from_slice(&2u16.to_le_bytes());
    ext_data.extend_from_slice(&[0xDE, 0xAD]);
    ext_data.extend_from_slice(&plain_data[HEADER_LEN..]);
    seal_wire_crc(&mut ext_data, &[]);
    r.handle(Timestamp(5), Input::Message(Bytes::from(ext_data))).unwrap();
    assert_eq!(r.metrics().messages_rejected, 4);
    assert_eq!(r.custody.get(&data_id), Some(&data_bytes));
}

#[test]
fn prune_peer_incarnations_keeps_schedule_only_and_dedup_only_peers() {
    let mut r = started_replica(0, &[0, 1, 2]);
    let env = |from: u32, inc: u64| Envelope {
        cluster_id: r.wire.cluster_id,
        from: NodeId(from),
        to: NodeId(0),
        commit_index: 0,
        from_incarnation: inc,
        broadcast: false,
    };
    // Peer 1 is in schedule (not in dedup) with observed incarnation 5.
    r.handle(
        Timestamp(1),
        Input::Message(Message { env: env(1, 5), body: Body::CatchUp { from: Slot(0) } }.encode()),
    )
    .unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);

    // Peer 9 is in dedup (not in schedule) with incarnation 3; peer 8 is in neither.
    r.peer_incarnations.get_or_insert_with(Default::default).0.insert(NodeId(8), 7);
    let mut cs_dedup = crate::dedup::Dedup::default();
    cs_dedup.first_time(NodeId(9), 3, crate::types::ProposalId(0));
    let cs = CoreState {
        cluster_id: r.cfg.as_config().cluster_id,
        next: 1,
        leaders: alloc::vec![NodeId(0), NodeId(1), NodeId(2)],
        schedule: Schedule::with_order(alloc::vec![NodeId(0), NodeId(1), NodeId(2)]),
        dedup: cs_dedup,
    }
    .encode();
    r.install_snapshot(Timestamp(2), Slot(0), cs).unwrap();
    r.poll_actions(&mut out);
    r.prune_peer_incarnations();

    let map = &r.peer_incarnations.as_ref().unwrap().0;
    assert_eq!(map.get(&NodeId(1)), Some(&5), "schedule-only peer must be retained");
    assert_eq!(map.get(&NodeId(9)), Some(&3), "dedup-only peer must be retained");
    assert_eq!(map.get(&NodeId(8)), None, "peer in neither schedule nor dedup must be pruned");
}
