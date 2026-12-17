use super::*;
use crate::api::{Outbound, outbound_class};
use crate::proposal::tests::prop;

#[path = "codec/prop_tests.rs"]
mod prop_tests;

const CTX: WireCtx = WireCtx { cluster_id: [0xAB; 16], max_message_bytes: 1 << 20, max_value_bytes: 1 << 19 };

fn env() -> Envelope {
    Envelope {
        cluster_id: [0xAB; 16],
        from: NodeId(1),
        to: NodeId(2),
        commit_index: 9,
        from_incarnation: 1,
        broadcast: false,
    }
}

fn hex(s: &str) -> Vec<u8> {
    let s: Vec<u8> = s.bytes().filter(u8::is_ascii_hexdigit).collect();
    s.chunks(2).map(|c| u8::from_str_radix(core::str::from_utf8(c).unwrap(), 16).unwrap()).collect()
}

// Wire v5: magic("QP") | ver(5) | flags | crc(4) | cluster_id(16) | from(4) | to(4) | commit(8) | inc(8) | msg_count(2)
const ENVELOPE_HEX: &str = "5150 05 FF 00000000 abababababababababababababababab 01000000 02000000 0900000000000000 0100000000000000 0100";

fn golden(flags: &str, kind: &str, body_hex: &str) -> Vec<u8> {
    let body = hex(body_hex);
    let mut out = hex(&ENVELOPE_HEX.replace("FF", flags).replace(' ', ""));
    out.push(hex(kind)[0]);
    out.push(0); // sub_flags
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    seal_wire_crc(&mut out, &[]);
    out
}

fn request() -> Message {
    let proposal = Proposal {
        priority: 0x0102,
        key: ValueKey { origin: NodeId(3), incarnation: 4, seq: 5 },
        value: Bytes::from_static(b"hi"),
    };
    Message { env: env(), body: Body::RecordRequest { slot: Slot(6), step: 4, proposal } }
}

#[test]
fn record_request_and_reply_match_golden_bytes_v4() {
    let req_body =
        "0600000000000000 04000000 0201000000000000 03000000 0400000000000000 0500000000000000 02000000 6869";
    assert_eq!(request().encode().to_vec(), golden("00", "01", req_body));

    let first = WireProposal {
        priority: 1,
        key: ValueKey { origin: NodeId(3), incarnation: 4, seq: 5 },
        value: None,
    };
    let reply = Message {
        env: env(),
        body: Body::RecordReply {
            slot: Slot(6),
            req_incarnation: 9,
            req_step: 4,
            step: 5,
            first: Some(first),
            prev_agg: None,
        },
    };
    let reply_body = "0600000000000000 0900000000000000 04000000 05000000 02 0100000000000000 03000000 0400000000000000 0500000000000000 00";
    assert_eq!(reply.encode().to_vec(), golden("00", "02", reply_body));
}

#[test]
fn decided_data_fetch_and_entries_match_golden_bytes_v4() {
    let key = ValueKey { origin: NodeId(3), incarnation: 4, seq: 5 };
    let dec = Message { env: env(), body: Body::Decided { slot: Slot(6), priority: 0x0102, key } };
    let dec_body = "0600000000000000 0201000000000000 03000000 0400000000000000 0500000000000000";
    let bytes = dec.encode();
    assert_eq!(bytes.to_vec(), golden("00", "03", dec_body));
    assert_eq!(Message::decode(&bytes, &CTX), Ok(dec));

    let data_id_hex = "03000000 0400000000000000 0500000000000000";
    let did = DataId { origin: NodeId(3), incarnation: 4, seq: 5 };
    let data = Message { env: env(), body: Body::Data { id: did, bytes: Bytes::from_static(b"hi") } };
    assert_eq!(data.encode().to_vec(), golden("08", "0d", &[data_id_hex, "02000000 6869"].join(" ")));

    let fetch = Message { env: env(), body: Body::Fetch { slot: Slot(6), ids: alloc::vec![did] } };
    assert_eq!(
        fetch.encode().to_vec(),
        golden("00", "0e", &["0600000000000000 01000000", data_id_hex].join(" "))
    );

    let proposal = Proposal { priority: 0x0102, key, value: Bytes::from_static(b"v") };
    let entries = Message {
        env: env(),
        body: Body::Entries {
            first: Slot(6),
            proposals: alloc::vec![proposal],
            content: alloc::vec![(did, Bytes::from_static(b"hi"))],
        },
    };
    let e_body = [
        "0600000000000000 01000000",
        "0201000000000000 03000000 0400000000000000 0500000000000000 01000000 76",
        "01000000",
        data_id_hex,
        "02000000 6869",
    ]
    .join(" ");
    assert_eq!(entries.encode().to_vec(), golden("08", "05", &e_body));
    assert_eq!(Message::decode(&entries.encode(), &CTX), Ok(entries));
}

#[test]
fn control_and_read_messages_match_golden_bytes_v4() {
    let ack = Message { env: env(), body: Body::ForwardAck { seqs: alloc::vec![7, 9] } };
    assert_eq!(ack.encode().to_vec(), golden("04", "0a", "02000000 0700000000000000 0900000000000000"));

    let fwd = Message { env: env(), body: Body::Forward { seq: 7, batch: Bytes::from_static(b"ab") } };
    assert_eq!(fwd.encode().to_vec(), golden("00", "06", "0700000000000000 02000000 6162"));

    let probe = Message {
        env: env(),
        body: Body::RttProbe {
            incarnation: 2,
            sent: 5,
            commit: 0x0304,
            table: alloc::vec![(NodeId(3), 0x0102)],
        },
    };
    let p_body = "0200000000000000 0500000000000000 0403000000000000 01000000 03000000 0201000000000000";
    assert_eq!(probe.encode().to_vec(), golden("04", "0b", p_body));

    let rtt_reply = Message { env: env(), body: Body::RttReply { incarnation: 2, sent: 5 } };
    assert_eq!(rtt_reply.encode().to_vec(), golden("04", "0c", "0200000000000000 0500000000000000"));

    let rq = Message { env: env(), body: Body::ReadQuery { incarnation: 3, round: 7 } };
    assert_eq!(rq.encode().to_vec(), golden("00", "08", "0300000000000000 0700000000000000"));

    let rr = Message { env: env(), body: Body::ReadReply { incarnation: 3, round: 7, high: Slot(0x0102) } };
    assert_eq!(
        rr.encode().to_vec(),
        golden("00", "09", "0300000000000000 0700000000000000 0201000000000000")
    );
}

#[test]
fn peek_header_and_two_segment_broadcast_frames_work() {
    let payload = Bytes::from(alloc::vec![0x5Au8; 2048]);
    let did = DataId { origin: NodeId(3), incarnation: 4, seq: 5 };
    let frame = Message::encode_broadcast_frame(
        [0xAB; 16],
        NodeId(1),
        1,
        9,
        &Body::Data { id: did, bytes: payload.clone() },
        None,
    );
    assert_eq!(frame.head().len(), HEADER_LEN + 6 + 24);
    assert_eq!(frame.tail().as_ptr(), payload.as_ptr());

    let hdr = peek_header(frame.head()).unwrap();
    assert!(hdr.is_broadcast());
    assert_eq!(hdr.class(), OutboundClass::Bulk);
    assert_eq!(hdr.to, NodeId(u32::MAX));
    assert_eq!(hdr.from_incarnation, 1);
    assert_eq!(hdr.msg_count, 1);

    let full = frame.to_bytes();
    assert_eq!(peek_header(&full[..HEADER_LEN]), Some(hdr));
    assert_eq!(peek_header(&full[..HEADER_LEN - 1]), None);
    let decoded = Message::decode(&full, &CTX).unwrap();
    assert!(decoded.env.broadcast);
    assert_eq!(decoded.env.to, NodeId(u32::MAX));

    // Reject broadcast with non-MAX `to`, critical flags, msg_count=0/257, bad CRC, or v4.
    let mut bad = full[..HEADER_LEN].to_vec();
    bad[28..32].copy_from_slice(&2u32.to_le_bytes());
    assert_eq!(peek_header(&bad), None);
    let mut bad_full = full.to_vec();
    bad_full[28..32].copy_from_slice(&2u32.to_le_bytes());
    seal_wire_crc(&mut bad_full, &[]);
    assert_eq!(Packet::decode(&Bytes::from(bad_full), &CTX), Err(DecodeError::BadTag));

    let mut bad_crc = full.to_vec();
    bad_crc[HEADER_LEN] ^= 0x01;
    assert_eq!(Packet::decode(&Bytes::from(bad_crc), &CTX), Err(DecodeError::BadChecksum));

    let mut crit = full[..HEADER_LEN].to_vec();
    crit[3] |= 0x10;
    assert_eq!(peek_header(&crit), None);
    let mut zero_cnt = full[..HEADER_LEN].to_vec();
    zero_cnt[48..50].copy_from_slice(&0u16.to_le_bytes());
    assert_eq!(peek_header(&zero_cnt), None);
    zero_cnt[48..50].copy_from_slice(&257u16.to_le_bytes());
    assert_eq!(peek_header(&zero_cnt), None);
    let mut v4 = full[..HEADER_LEN].to_vec();
    v4[2] = 4;
    assert_eq!(peek_header(&v4), None);
}

#[test]
fn forward_compat_skips_extensions_unknown_submessages_and_trailing_fields() {
    // Unknown non-critical sub-message + known sub-message with trailing bytes + header ext.
    let known = request().encode();
    let mut v = known[..HEADER_LEN].to_vec();
    v[3] |= FLAG_HAS_EXT;
    v[48..50].copy_from_slice(&2u16.to_le_bytes());
    v.extend_from_slice(&3u16.to_le_bytes());
    v.extend_from_slice(b"ext");
    // Unknown non-critical sub-message (kind=200, flags=0x01, body="abcd")
    v.push(200);
    v.push(0x01);
    v.extend_from_slice(&4u32.to_le_bytes());
    v.extend_from_slice(b"abcd");
    // Known sub-message with 3 trailing bytes inside sub_len
    let sub_start = v.len();
    v.extend_from_slice(&known[HEADER_LEN..]);
    let old_len =
        u32::from_le_bytes([v[sub_start + 2], v[sub_start + 3], v[sub_start + 4], v[sub_start + 5]]);
    v[sub_start + 2..sub_start + 6].copy_from_slice(&(old_len + 3).to_le_bytes());
    v.extend_from_slice(b"xyz");
    seal_wire_crc(&mut v, &[]);

    let pkt = Packet::decode(&Bytes::from(v.clone()), &CTX).unwrap();
    assert_eq!(pkt.bodies, alloc::vec![request().body]);

    // Known sub-message with SUB_FLAG_CRITICAL set must decode cleanly.
    let mut crit_known = known.to_vec();
    crit_known[HEADER_LEN + 1] = SUB_FLAG_CRITICAL;
    seal_wire_crc(&mut crit_known, &[]);
    let crit_bytes = Bytes::from(crit_known);
    assert_eq!(
        Packet::decode(&crit_bytes, &CTX),
        Ok(Packet { env: env(), bodies: alloc::vec![request().body] })
    );
    assert_eq!(decode_fast(&crit_bytes, &CTX), Ok(DecodedPacket::One(env(), request().body)));

    // Unknown critical sub-message must fail UnknownKind.
    let mut crit_sub = known[..HEADER_LEN].to_vec();
    crit_sub.push(200);
    crit_sub.push(SUB_FLAG_CRITICAL);
    crit_sub.extend_from_slice(&1u32.to_le_bytes());
    crit_sub.push(0);
    seal_wire_crc(&mut crit_sub, &[]);
    assert_eq!(Packet::decode(&Bytes::from(crit_sub.clone()), &CTX), Err(DecodeError::UnknownKind));

    // Only unknown non-critical sub-message decodes cleanly to empty bodies.
    crit_sub[HEADER_LEN + 1] = 0;
    seal_wire_crc(&mut crit_sub, &[]);
    let empty_bytes = Bytes::from(crit_sub);
    assert_eq!(decode_fast(&empty_bytes, &CTX), Ok(DecodedPacket::Empty));
    let empty_pkt = Packet::decode(&empty_bytes, &CTX).unwrap();
    assert!(empty_pkt.bodies.is_empty());

    // Multi-message packets whose unknown non-critical sub-messages leave 1 or 0 bodies in decode_fast.
    let mut one_known = known[..HEADER_LEN].to_vec();
    one_known[48..50].copy_from_slice(&2u16.to_le_bytes());
    one_known.extend_from_slice(&[0xfe, 0, 1, 0, 0, 0, 0]);
    one_known.extend_from_slice(&known[HEADER_LEN..]);
    seal_wire_crc(&mut one_known, &[]);
    assert_eq!(decode_fast(&Bytes::from(one_known), &CTX), Ok(DecodedPacket::One(env(), request().body)));

    let mut two_unknown = known[..HEADER_LEN].to_vec();
    two_unknown[48..50].copy_from_slice(&2u16.to_le_bytes());
    two_unknown.extend_from_slice(&[0xfe, 0, 1, 0, 0, 0, 0, 0xfe, 0, 1, 0, 0, 0, 0]);
    seal_wire_crc(&mut two_unknown, &[]);
    assert_eq!(decode_fast(&Bytes::from(two_unknown), &CTX), Ok(DecodedPacket::Empty));

    // Critical header flag fails BadTag.
    v[3] |= 0x20;
    seal_wire_crc(&mut v, &[]);
    assert_eq!(Packet::decode(&Bytes::from(v), &CTX), Err(DecodeError::BadTag));
}

#[test]
fn pre_allocation_and_bounds_checks_reject_malformed_inputs() {
    let bytes = request().encode();
    assert_eq!(
        Message::decode(&bytes, &WireCtx { cluster_id: [0; 16], ..CTX }),
        Err(DecodeError::WrongCluster)
    );

    let mut v4 = bytes.to_vec();
    v4[2] = 4;
    assert_eq!(Message::decode(&Bytes::from(v4), &CTX), Err(DecodeError::BadVersion));

    let mut oversize_val = bytes.to_vec();
    let n = oversize_val.len();
    oversize_val[n - 6..n - 2].copy_from_slice(&u32::MAX.to_le_bytes());
    seal_wire_crc(&mut oversize_val, &[]);
    assert_eq!(Message::decode(&Bytes::from(oversize_val), &CTX), Err(DecodeError::Truncated));

    let mut trailing = bytes.to_vec();
    trailing.push(0);
    seal_wire_crc(&mut trailing, &[]);
    assert_eq!(Message::decode(&Bytes::from(trailing), &CTX), Err(DecodeError::Trailing));

    let tight_val = WireCtx { max_value_bytes: 1, ..CTX };
    assert_eq!(Message::decode(&bytes, &tight_val), Err(DecodeError::TooLarge));
    let tight_msg = WireCtx { max_message_bytes: bytes.len() as u32 - 1, ..CTX };
    assert_eq!(Message::decode(&bytes, &tight_msg), Err(DecodeError::TooLarge));
    let exact_msg = WireCtx { max_message_bytes: bytes.len() as u32, ..CTX };
    assert_eq!(Message::decode(&bytes, &exact_msg), Ok(request()));

    let fetch = Message {
        env: env(),
        body: Body::Fetch {
            slot: Slot(6),
            ids: alloc::vec![DataId { origin: NodeId(3), incarnation: 4, seq: 5 }],
        },
    };
    let mut fv = fetch.encode().to_vec();
    let fn_pos = fv.len() - 24;
    fv[fn_pos..fn_pos + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    seal_wire_crc(&mut fv, &[]);
    assert_eq!(Message::decode(&Bytes::from(fv), &CTX), Err(DecodeError::Truncated));

    // Kills `replace + with - in decode_body` for Entries content checked_u32_count(DATA_ID_LEN + 4):
    // nc = 2 with 32 content bytes (< 2 * 24 = 48, == 2 * 16) must fail Truncated before reading
    // the oversized value length (8 > max_value_bytes = 4).
    let mut sub_body = alloc::vec![0u8; 8 + 4 + 4 + 20 + 4 + 8];
    sub_body[12..16].copy_from_slice(&2u32.to_le_bytes()); // nc = 2
    sub_body[36..40].copy_from_slice(&8u32.to_le_bytes()); // value len = 8 > max_value_bytes
    let mut ent = bytes[..HEADER_LEN].to_vec();
    ent.push(5); // KIND_ENTRIES
    ent.push(0);
    ent.extend_from_slice(&(sub_body.len() as u32).to_le_bytes());
    ent.extend_from_slice(&sub_body);
    seal_wire_crc(&mut ent, &[]);
    assert_eq!(
        Message::decode(&Bytes::from(ent), &WireCtx { max_value_bytes: 4, ..CTX }),
        Err(DecodeError::Truncated)
    );
}

#[test]
fn outbound_class_and_coalesce_outbound_preserve_order_and_limits() {
    let mk = |to: u32, commit_index: u64, body: Body| Outbound {
        to: NodeId(to),
        frame: Message { env: Envelope { to: NodeId(to), commit_index, ..env() }, body }.encode_frame(),
    };
    let bcast = |to: u32, body: &Body| Outbound {
        to: NodeId(to),
        frame: Message::encode_broadcast_frame([0xAB; 16], NodeId(1), 1, 9, body, None),
    };
    let did = DataId { origin: NodeId(3), incarnation: 4, seq: 5 };
    let big_data = Body::Data { id: did, bytes: Bytes::from(alloc::vec![7u8; 2048]) };
    let ack = Body::ForwardAck { seqs: alloc::vec![1] };
    let raw = Outbound { to: NodeId(2), frame: Frame::from_bytes(Bytes::from_static(b"x")) };

    assert!(!has_coalesce_pair(&[
        mk(2, 5, Body::CatchUp { from: Slot(1) }),
        mk(3, 5, Body::CatchUp { from: Slot(1) }),
        mk(2, 6, ack.clone()),
        raw.clone(),
        mk(2, 7, Body::CatchUp { from: Slot(2) }),
    ]));

    assert!(!has_coalesce_pair(&[
        mk(2, 5, Body::CatchUp { from: Slot(1) }),
        mk(2, 9, Body::CatchUp { from: Slot(2) }),
    ]));

    let items = alloc::vec![
        mk(2, 5, Body::CatchUp { from: Slot(1) }),
        bcast(3, &Body::Compacted { through: Slot(2) }),
        mk(2, 5, Body::CatchUp { from: Slot(2) }),
        mk(2, 6, ack.clone()),
        raw.clone(),
        mk(2, 10, Body::CatchUp { from: Slot(3) }),
        bcast(2, &big_data),
    ];
    assert!(has_coalesce_pair(&items));
    let out = coalesce_outbound(items, 64 * 1024);
    assert_eq!(out.len(), 6);
    assert!(matches!(decode_fast(&out[0].frame.to_bytes(), &CTX), Ok(DecodedPacket::Many(_))));
    let p0 = Packet::decode(&out[0].frame.to_bytes(), &CTX).unwrap();
    assert_eq!(p0.env.commit_index, 5);
    assert_eq!(p0.bodies.len(), 2);
    assert!(peek_header(out[1].frame.head()).unwrap().is_broadcast());
    assert_eq!(out[2].class(), OutboundClass::Control);
    assert_eq!(out[3].frame.head(), b"x");
    assert!(!out[5].frame.tail().is_empty());
    assert_eq!(outbound_class(&out[5].frame), OutboundClass::Bulk);
    assert_eq!(outbound_class(&Frame::from_bytes(Bytes::from_static(b"bad"))), OutboundClass::Consensus);
    assert_eq!(
        outbound_class(&Frame::from_bytes(Bytes::from_static(b"QP\x03\x04"))),
        OutboundClass::Consensus
    );
    assert_eq!(outbound_class(&Frame::from_bytes(Bytes::from_static(b"QP\x05\x04"))), OutboundClass::Control);

    // Consensus Forward never overtakes Bulk Data for the same peer.
    let fwd = mk(2, 1, Body::Forward { seq: 1, batch: Bytes::from_static(b"a") });
    let small_data = mk(2, 1, Body::Data { id: did, bytes: Bytes::from_static(b"b") });
    let no_overtake = alloc::vec![fwd.clone(), small_data.clone(), fwd.clone()];
    assert!(!has_coalesce_pair(&no_overtake));
    assert_eq!(coalesce_outbound(no_overtake, 64 * 1024).len(), 3);
}

#[test]
fn data_and_record_request_split_and_coalesce_boundary() {
    let did = DataId { origin: NodeId(3), incarnation: 4, seq: 5 };
    let mk_data = |len| {
        Message { env: env(), body: Body::Data { id: did, bytes: Bytes::from(alloc::vec![1u8; len]) } }
            .encode_frame()
    };
    let data_1024 = mk_data(COALESCE_MAX_FRAME_BYTES - 80);
    assert_eq!(data_1024.len(), COALESCE_MAX_FRAME_BYTES);
    assert!(data_1024.tail().is_empty());
    let out_1024 = Outbound { to: NodeId(2), frame: data_1024 };
    assert_eq!(coalesce_outbound(alloc::vec![out_1024.clone(), out_1024], 64 * 1024).len(), 1);

    let data_1025 = mk_data(COALESCE_MAX_FRAME_BYTES - 79);
    assert_eq!(data_1025.len(), COALESCE_MAX_FRAME_BYTES + 1);
    assert!(!data_1025.tail().is_empty());

    let mk_req = |len| {
        let mut p = prop(9, 1, 0);
        p.value = Bytes::from(alloc::vec![2u8; len]);
        Message { env: env(), body: Body::RecordRequest { slot: Slot(6), step: 4, proposal: p } }
            .encode_frame()
    };
    let req_1024 = mk_req(COALESCE_MAX_FRAME_BYTES - 100);
    assert_eq!(req_1024.len(), COALESCE_MAX_FRAME_BYTES);
    assert!(req_1024.tail().is_empty());

    let req_1025 = mk_req(COALESCE_MAX_FRAME_BYTES - 99);
    assert_eq!(req_1025.len(), COALESCE_MAX_FRAME_BYTES + 1);
    assert!(!req_1025.tail().is_empty());
}

#[test]
fn reader_and_coalesce_boundary_edge_cases() {
    let b = Bytes::from_static(b"abc");
    let mut r = Reader::new(&b);
    assert_eq!(r.u8(), Ok(b'a'));
    assert_eq!(r.remaining(), 2);
    assert_eq!(Reader::new(&Bytes::new()).peek_u8(), Err(DecodeError::Truncated));

    let body = Body::CatchUp { from: Slot(1) };
    let base = Message { env: env(), body: body.clone() }.encode();
    for flag in [FLAG_HAS_EXT, 0x10] {
        let mut raw = base.to_vec();
        raw[3] |= flag;
        let out = Outbound { to: NodeId(2), frame: Frame::from_bytes(Bytes::from(raw)) };
        assert_eq!(coalesce_outbound(alloc::vec![out.clone(), out], 64 * 1024).len(), 2);
    }

    let f1 = Outbound { to: NodeId(2), frame: Frame::from_bytes(base) };
    let exact_cap = f1.frame.len() + (f1.frame.len() - HEADER_LEN);
    assert_eq!(coalesce_outbound(alloc::vec![f1.clone(), f1.clone()], exact_cap).len(), 1);
    assert_eq!(coalesce_outbound(alloc::vec![f1.clone(), f1.clone()], exact_cap - 1).len(), 2);
    let f3 = Outbound {
        to: NodeId(2),
        frame: Message { env: Envelope { from: NodeId(99), ..env() }, body: body.clone() }.encode_frame(),
    };
    assert_eq!(coalesce_outbound(alloc::vec![f1.clone(), f3], 64 * 1024).len(), 2);
    let f_inc2 = Outbound {
        to: NodeId(2),
        frame: Message { env: Envelope { from_incarnation: 2, ..env() }, body }.encode_frame(),
    };
    assert!(!has_coalesce_pair(&[f1.clone(), f_inc2.clone()]));
    assert_eq!(coalesce_outbound(alloc::vec![f1.clone(), f_inc2], 64 * 1024).len(), 2);
    assert_eq!(coalesce_outbound(alloc::vec![f1; MAX_BATCH_MESSAGES + 1], 64 * 1024).len(), 2);
}

#[test]
fn elided_value_resolves_only_against_the_same_key() {
    let mine = prop(9, 1, 0);
    let elided = reply_proposal(&mine, mine.key);
    assert_eq!(elided.value, None);
    assert_eq!(elided.clone().resolve(&mine), Some(mine.clone()));
    assert_eq!(elided.resolve(&prop(9, 2, 0)), None);
}

#[test]
fn decode_header_accepts_exact_header_len_for_magic_check() {
    let exact = Bytes::from_static(&[0u8; HEADER_LEN]);
    assert_eq!(decode_header(&exact, &CTX).err(), Some(DecodeError::BadMagic));
    assert_eq!(decode_header(&exact.slice(..HEADER_LEN - 1), &CTX).err(), Some(DecodeError::Truncated));
}
