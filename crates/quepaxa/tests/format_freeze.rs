//! Golden binary compatibility tests for QuePaxa 1.0 formats:
//! Wire v5, Durable v4 (header CRC-32C + 2-segment Frame), and CoreState v7.

mod common;

use bytes::Bytes;
use common::{T0, config, drain, settle};
use quepaxa::{
    Action, Config, Error, Frame, Input, NodeId, Outbound, OutboundClass, PersistMode, Replica, Slot,
    peek_header,
};

const CLUSTER: [u8; 16] = [0xAB; 16];
const WIRE_FLAG_BROADCAST: u8 = 1 << 0;
const WIRE_FLAG_HAS_EXT: u8 = 1 << 1;
const DURABLE_FLAG_HAS_EXT: u8 = 1 << 0;
const SUB_FLAG_CRITICAL: u8 = 0x80;

fn crc32c_sw(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 != 0 { (crc >> 1) ^ 0x82F6_3B78 } else { crc >> 1 };
        }
    }
    !crc
}

struct WireHdr {
    flags: u8,
    cluster_id: [u8; 16],
    from: u32,
    to: u32,
    commit_index: u64,
    msg_count: u16,
}

fn wire_packet(hdr: WireHdr, ext: Option<&[u8]>, subs: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(50 + ext.map_or(0, |e| 2 + e.len()) + subs.len());
    out.extend_from_slice(b"QP");
    out.push(5);
    out.push(hdr.flags);
    out.extend_from_slice(&[0u8; 4]);
    out.extend_from_slice(&hdr.cluster_id);
    out.extend_from_slice(&hdr.from.to_le_bytes());
    out.extend_from_slice(&hdr.to.to_le_bytes());
    out.extend_from_slice(&hdr.commit_index.to_le_bytes());
    out.extend_from_slice(&1u64.to_le_bytes()); // from_incarnation
    out.extend_from_slice(&hdr.msg_count.to_le_bytes());
    if let Some(ext_bytes) = ext {
        out.extend_from_slice(&(ext_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(ext_bytes);
    }
    out.extend_from_slice(subs);
    let mut covered = Vec::with_capacity(out.len() - 4);
    covered.extend_from_slice(&out[0..4]);
    covered.extend_from_slice(&out[8..]);
    out[4..8].copy_from_slice(&crc32c_sw(&covered).to_le_bytes());
    out
}

fn hdr(flags: u8, cluster_id: [u8; 16], from: u32, to: u32, msg_count: u16) -> WireHdr {
    WireHdr { flags, cluster_id, from, to, commit_index: 0, msg_count }
}

fn sub_msg(kind: u8, sub_flags: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(6 + body.len());
    out.push(kind);
    out.push(sub_flags);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    out
}

fn durable_record(version: u8, flags: u8, kind: u8, body: &[u8], ext: Option<&[u8]>) -> Vec<u8> {
    let mut out = Vec::with_capacity(13 + body.len() + ext.map_or(0, |e| 2 + e.len()));
    out.extend_from_slice(b"QR");
    out.push(version);
    out.push(flags);
    out.extend_from_slice(&[0u8; 4]);
    out.push(kind);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    if let Some(ext_bytes) = ext {
        out.extend_from_slice(&(ext_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(ext_bytes);
    }
    let mut covered = Vec::with_capacity(out.len() - 4);
    covered.extend_from_slice(&out[0..4]);
    covered.extend_from_slice(&out[8..]);
    let crc = crc32c_sw(&covered);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    out
}

fn started(id: u32, members: &[u32]) -> (Replica, Vec<Bytes>) {
    let mut cfg =
        Config::new(CLUSTER, NodeId(id), members.iter().copied().map(NodeId).collect(), [id as u8 + 1; 32]);
    cfg.max_batch_bytes = 16 * 1024;
    cfg.max_message_bytes = 64 * 1024;
    let mut r = Replica::bootstrap(cfg, T0).unwrap();
    let mut disk = Vec::new();
    settle(&mut r, &mut disk);
    (r, disk)
}

fn send_bytes(r: &mut Replica, raw: Vec<u8>) -> Vec<Action> {
    r.handle(T0, Input::Message(Bytes::from(raw))).unwrap();
    drain(r)
}

fn read_query_body(incarnation: u64, round: u64) -> Vec<u8> {
    let mut b = Vec::with_capacity(16);
    b.extend_from_slice(&incarnation.to_le_bytes());
    b.extend_from_slice(&round.to_le_bytes());
    b
}

#[test]
fn wire_v5_golden_headers_classes_broadcast_and_multi_msg() {
    let mut cfg = Config::new([7; 16], NodeId(0), vec![NodeId(0), NodeId(1), NodeId(2)], [1; 32]);
    let default_r = Replica::bootstrap(cfg.clone(), T0).unwrap();
    assert_eq!(&default_r.wire_cluster_id()[..8], &[7; 8]);
    assert_ne!(default_r.wire_cluster_id(), [7; 16]);
    cfg.leader_order = vec![NodeId(2), NodeId(0), NodeId(1)];
    let custom_r = Replica::bootstrap(cfg, T0).unwrap();
    assert_eq!(&custom_r.wire_cluster_id()[..8], &[7; 8]);
    assert_ne!(custom_r.wire_cluster_id(), default_r.wire_cluster_id());

    // Golden header class bits: 0 = Consensus, 1<<2 = Control, 2<<2 = Bulk, 3<<2 = reserved -> Consensus.
    let sub = sub_msg(4, 0, &0u64.to_le_bytes()); // CatchUp(0)
    for (flags, expected_class, is_bcast, to) in [
        (0x00, OutboundClass::Consensus, false, 0),
        (0x04, OutboundClass::Control, false, 0),
        (0x08, OutboundClass::Bulk, false, 0),
        (0x0C, OutboundClass::Consensus, false, 0),
        (WIRE_FLAG_BROADCAST | 0x08, OutboundClass::Bulk, true, u32::MAX),
    ] {
        let pkt = wire_packet(
            WireHdr { flags, cluster_id: CLUSTER, from: 1, to, commit_index: 9, msg_count: 1 },
            None,
            &sub,
        );
        let hdr = peek_header(&pkt).expect("valid Wire v5 header");
        assert_eq!(hdr.version, 5);
        assert_eq!(hdr.flags, flags);
        assert_eq!(hdr.cluster_id, CLUSTER);
        assert_eq!(hdr.from, NodeId(1));
        assert_eq!(hdr.to, NodeId(to));
        assert_eq!(hdr.commit_index, 9);
        assert_eq!(hdr.from_incarnation, 1);
        assert_eq!(hdr.msg_count, 1);
        assert_eq!(hdr.is_broadcast(), is_bcast);
        assert_eq!(hdr.class(), expected_class);
    }

    // Golden broadcast packet (msg_count=1, ReadQuery) and multi-message packet (msg_count=2) accepted by Replica.
    let (mut r, _disk) = started(0, &[0, 1, 2]);
    let w = r.wire_cluster_id();
    let rq1 = sub_msg(8, 0, &read_query_body(1, 10));
    let bcast_pkt = wire_packet(hdr(WIRE_FLAG_BROADCAST, w, 1, u32::MAX, 1), None, &rq1);
    let actions = send_bytes(&mut r, bcast_pkt);
    assert_eq!(r.metrics().messages_rejected, 0);
    assert!(actions.iter().any(|a| matches!(a, Action::Send(o) if o.to == NodeId(1))));

    let mut two_subs = sub_msg(8, 0, &read_query_body(1, 11));
    two_subs.extend_from_slice(&sub_msg(8, 0, &read_query_body(1, 12)));
    let multi_pkt = wire_packet(hdr(0x00, w, 1, 0, 2), None, &two_subs);
    assert_eq!(peek_header(&multi_pkt).unwrap().msg_count, 2);
    let actions = send_bytes(&mut r, multi_pkt);
    assert_eq!(r.metrics().messages_rejected, 0);
    let reply_count = actions.iter().filter(|a| matches!(a, Action::Send(o) if o.to == NodeId(1))).count();
    assert!(reply_count >= 1, "expected ReadReply send(s), got {actions:?}");
}

#[test]
fn wire_v5_zero_copy_two_segment_broadcast_on_replica() {
    let (mut r0, _) = started(0, &[0, 1, 2]);
    r0.propose(T0, Bytes::from(vec![0x5Au8; 4096])).unwrap();
    let actions = drain(&mut r0);
    let sends: Vec<Outbound> = actions
        .into_iter()
        .flat_map(|a| match a {
            Action::Send(o) => vec![o],
            Action::Persist { then, .. } => then,
            _ => vec![],
        })
        .collect();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0].class(), OutboundClass::Consensus);
    assert!(!sends[0].frame.tail().is_empty(), "large RecordRequest must emit 2-segment Frame");
    assert_eq!(
        sends[0].frame.tail_bytes().as_ptr(),
        sends[1].frame.tail_bytes().as_ptr(),
        "broadcast must share payload zero-copy"
    );
    let hdr_info = peek_header(sends[0].frame.head()).expect("head carries Wire v5 header");
    assert!(hdr_info.is_broadcast());
    assert_eq!(hdr_info.cluster_id, r0.wire_cluster_id());
    assert_eq!(hdr_info.to, NodeId(u32::MAX));

    let (h, t) = sends[0].frame.as_slices();
    let rebuilt = Frame::from_parts(Bytes::copy_from_slice(h), Bytes::copy_from_slice(t));
    assert_eq!(rebuilt, sends[0].frame);
    let mut staged = vec![0u8; sends[0].frame.len()];
    assert_eq!(sends[0].frame.copy_into(&mut staged), sends[0].frame.len());
    assert_eq!(Bytes::from(staged), sends[0].frame.to_bytes());
}

#[test]
fn wire_v5_safe_skipping_and_rejections() {
    let (mut r, _disk) = started(0, &[0, 1, 2]);
    let w = r.wire_cluster_id();

    // 1. Header extension + unknown non-critical sub-message + trailing bytes inside sub_len.
    let mut rq_with_trailing = read_query_body(1, 20);
    rq_with_trailing.extend_from_slice(b"minor-field");
    let mut subs = sub_msg(200, 0x01, b"unknown-body");
    subs.extend_from_slice(&sub_msg(8, 0, &rq_with_trailing));
    let compat_pkt = wire_packet(hdr(WIRE_FLAG_HAS_EXT, w, 1, 0, 2), Some(b"hdr-ext"), &subs);
    assert!(peek_header(&compat_pkt).is_some());
    let actions = send_bytes(&mut r, compat_pkt);
    assert_eq!(r.metrics().messages_rejected, 0);
    assert!(actions.iter().any(|a| matches!(a, Action::Send(o) if o.to == NodeId(1))));

    // 2. Packet containing ONLY an unknown non-critical sub-message must NOT increment messages_rejected.
    let only_unknown = wire_packet(hdr(0, w, 1, 0, 1), None, &sub_msg(201, 0x00, b"skip-me"));
    send_bytes(&mut r, only_unknown);
    assert_eq!(r.metrics().messages_rejected, 0);

    // 3. Rejections: critical header flags, critical unknown sub-message, Wire v3, wrong cluster,
    //    broadcast with to != u32::MAX, invalid msg_count, and pre-allocation oversize lengths.
    let valid_rq = sub_msg(8, 0, &read_query_body(1, 21));
    let mut rejected = Vec::new();

    // Critical header flag (0x10..0x80)
    let crit_hdr = wire_packet(hdr(0x10, w, 1, 0, 1), None, &valid_rq);
    assert_eq!(peek_header(&crit_hdr), None);
    rejected.push(crit_hdr);

    // Unknown critical sub-message (sub_flags bit 7 = 1)
    rejected.push(wire_packet(hdr(0, w, 1, 0, 1), None, &sub_msg(200, SUB_FLAG_CRITICAL, b"crit")));

    // Wire v4
    let mut v4 = wire_packet(hdr(0, w, 1, 0, 1), None, &valid_rq);
    v4[2] = 4;
    assert_eq!(peek_header(&v4), None);
    rejected.push(v4);

    // Bad CRC-32C
    let mut bad_crc = wire_packet(hdr(0, w, 1, 0, 1), None, &valid_rq);
    let last = bad_crc.len() - 1;
    bad_crc[last] ^= 0x01;
    rejected.push(bad_crc);

    // Wrong cluster_id
    rejected.push(wire_packet(hdr(0, [0xCD; 16], 1, 0, 1), None, &valid_rq));

    // FLAG_BROADCAST with to != u32::MAX
    let bad_bcast = wire_packet(hdr(WIRE_FLAG_BROADCAST, w, 1, 0, 1), None, &valid_rq);
    assert_eq!(peek_header(&bad_bcast), None);
    rejected.push(bad_bcast);

    // msg_count = 0 and 257
    let cnt0 = wire_packet(hdr(0, w, 1, 0, 0), None, &[]);
    assert_eq!(peek_header(&cnt0), None);
    rejected.push(cnt0);
    let cnt257 = wire_packet(hdr(0, w, 1, 0, 257), None, &valid_rq);
    assert_eq!(peek_header(&cnt257), None);
    rejected.push(cnt257);

    // ext_len > remaining
    let mut bad_ext = wire_packet(hdr(WIRE_FLAG_HAS_EXT, w, 1, 0, 1), None, &[]);
    bad_ext.extend_from_slice(&100u16.to_le_bytes());
    bad_ext.extend_from_slice(b"short");
    rejected.push(bad_ext);

    // sub_len > remaining
    let mut bad_sub_len = wire_packet(hdr(0, w, 1, 0, 1), None, &[]);
    bad_sub_len.push(8);
    bad_sub_len.push(0);
    bad_sub_len.extend_from_slice(&u32::MAX.to_le_bytes());
    bad_sub_len.extend_from_slice(b"short");
    rejected.push(bad_sub_len);

    // Oversized message (> cfg.max_message_bytes = 64 KiB)
    rejected.push(wire_packet(hdr(0, w, 1, 0, 1), None, &sub_msg(200, 0, &vec![0u8; 70 * 1024])));

    // Oversized item counts: ForwardAck(u32::MAX), Fetch(u32::MAX), Entries(u32::MAX), Forward value(u32::MAX)
    rejected.push(wire_packet(hdr(0x04, w, 1, 0, 1), None, &sub_msg(10, 0, &u32::MAX.to_le_bytes())));
    let mut bad_fetch = 0u64.to_le_bytes().to_vec();
    bad_fetch.extend_from_slice(&u32::MAX.to_le_bytes());
    rejected.push(wire_packet(hdr(0, w, 1, 0, 1), None, &sub_msg(14, 0, &bad_fetch)));
    let mut bad_entries = 0u64.to_le_bytes().to_vec();
    bad_entries.extend_from_slice(&u32::MAX.to_le_bytes());
    rejected.push(wire_packet(hdr(0x08, w, 1, 0, 1), None, &sub_msg(5, 0, &bad_entries)));
    let mut bad_fwd = 1u64.to_le_bytes().to_vec();
    bad_fwd.extend_from_slice(&u32::MAX.to_le_bytes());
    rejected.push(wire_packet(hdr(0, w, 1, 0, 1), None, &sub_msg(6, 0, &bad_fwd)));

    let expected_rejects = rejected.len() as u64;
    for pkt in rejected {
        send_bytes(&mut r, pkt);
    }
    assert_eq!(r.metrics().messages_rejected, expected_rejects);
}

#[test]
fn wire_v5_critical_sub_flag_accepted_on_known_kind_rejected_on_unknown() {
    let (mut r, _disk) = started(0, &[0, 1, 2]);
    let w = r.wire_cluster_id();
    let crit_known =
        wire_packet(hdr(0, w, 1, 0, 1), None, &sub_msg(8, SUB_FLAG_CRITICAL, &read_query_body(1, 30)));
    let actions = send_bytes(&mut r, crit_known);
    assert_eq!(r.metrics().messages_rejected, 0);
    assert!(actions.iter().any(|a| matches!(a, Action::Send(o) if o.to == NodeId(1))));

    let crit_unknown = wire_packet(hdr(0, w, 1, 0, 1), None, &sub_msg(200, SUB_FLAG_CRITICAL, b"crit"));
    let actions = send_bytes(&mut r, crit_unknown);
    assert_eq!(r.metrics().messages_rejected, 1);
    assert!(actions.is_empty());
}

#[test]
fn durable_v4_golden_fixtures_two_segment_frames_and_rejections() {
    // Bootstrap persists Genesis + golden Incarnation(1) byte-for-byte.
    let mut r = Replica::bootstrap(config(&[0]), T0).unwrap();
    let startup = drain(&mut r);
    let Action::Persist { id, records, .. } = &startup[0] else { panic!("expected Persist") };
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].head()[8], 8, "KIND_GENESIS");
    assert_eq!(records[1].to_bytes().as_ref(), durable_record(4, 0, 1, &1u64.to_le_bytes(), None).as_slice());
    let mut disk = vec![records[0].to_bytes(), records[1].to_bytes()];
    r.handle(T0, Input::Persisted(*id)).unwrap();
    drain(&mut r);

    // Large payload proposal on single-member cluster emits 2-segment Decided record (head=53 B).
    let payload = Bytes::from(vec![0x33u8; 4096]);
    r.propose(T0, payload.clone()).unwrap();
    let mut two_seg_decided = None;
    let mut pending = drain(&mut r);
    while !pending.is_empty() {
        let mut acks = Vec::new();
        for a in pending.drain(..) {
            if let Action::Persist { id, records, mode, .. } = a {
                if mode.is_replace() {
                    disk.clear();
                }
                for rec in records {
                    if !rec.tail().is_empty() {
                        assert_eq!(rec.head().len(), 53, "Record::Decided head must be 53 B");
                        assert_eq!(&rec.head()[0..3], b"QR\x04");
                        assert_eq!(rec.head()[8], 4, "KIND_DECIDED");
                        two_seg_decided = Some(rec.clone());
                    }
                    disk.push(rec.into_bytes());
                }
                acks.push(id);
            }
        }
        for id in acks {
            r.handle(T0, Input::Persisted(id)).unwrap();
            pending.extend(drain(&mut r));
        }
    }
    assert!(two_seg_decided.is_some(), "expected 2-segment Record::Decided");

    // Compact emits 2-segment Record::Compacted (head=26 B, tail == core_state).
    let cs = r.core_state();
    assert_eq!(cs[0], 7, "CoreState v7");
    assert_eq!(cs[1], 0);
    assert_eq!(&cs[2..18], &[9; 16]);
    assert_eq!(&cs[2..10], &r.wire_cluster_id()[..8]);
    r.compact(T0, Slot(0), cs.clone()).unwrap();
    let compact_actions = drain(&mut r);
    let Action::Persist { records: compact_recs, mode: PersistMode::Replace, .. } = &compact_actions[0]
    else {
        panic!("expected replace Persist")
    };
    let compacted_frame = compact_recs.last().unwrap();
    assert_eq!(compacted_frame.head().len(), 26, "Record::Compacted head must be 26 B");
    assert_eq!(compacted_frame.head()[8], 5, "KIND_COMPACTED");
    assert_eq!(compacted_frame.tail(), cs.as_ref());

    // Verify 2-segment Data record emitted when a peer receives Body::Data + Forward > inline_batch_bytes.
    let (mut r_peer, _) = started(0, &[0, 1, 2]);
    let (mut f1, _) = started(1, &[0, 1, 2]);
    f1.propose(T0, payload).unwrap();
    let f1_sends: Vec<Outbound> = drain(&mut f1)
        .into_iter()
        .filter_map(|a| match a {
            Action::Send(o) if o.to == NodeId(0) => Some(o),
            _ => None,
        })
        .collect();
    assert!(
        f1_sends.iter().any(|o| o.class() == OutboundClass::Bulk && !o.frame.tail().is_empty()),
        "follower > inline_batch_bytes must emit 2-segment Bulk Data"
    );
    let mut peer_actions = Vec::new();
    for o in f1_sends {
        peer_actions.extend(send_bytes(&mut r_peer, o.frame.into_bytes().to_vec()));
    }
    let data_rec = peer_actions
        .iter()
        .find_map(|a| match a {
            Action::Persist { records, .. } => records.iter().find(|rec| rec.head().get(8) == Some(&7)),
            _ => None,
        })
        .expect("leader receiving Data+Forward must persist 2-segment Record::Data");
    assert_eq!(data_rec.head().len(), 37, "Record::Data head must be 37 B");
    assert!(!data_rec.tail().is_empty());

    // Safe skipping on Durable v4: FLAG_HAS_EXT + trailing bytes inside body_len.
    let mut ext_inc_body = 1u64.to_le_bytes().to_vec();
    ext_inc_body.extend_from_slice(b"minor-trailing");
    let ext_inc = Bytes::from(durable_record(4, DURABLE_FLAG_HAS_EXT, 1, &ext_inc_body, Some(b"ext")));
    let restarted = Replica::new(config(&[0]), [disk[0].clone(), ext_inc], T0).unwrap();
    assert_eq!(restarted.incarnation(), 2);

    // Replay golden Durable v4 Compacted record.
    let mut comp_body = 0u64.to_le_bytes().to_vec();
    comp_body.push(1); // was_member
    comp_body.extend_from_slice(&(cs.len() as u32).to_le_bytes());
    comp_body.extend_from_slice(&cs);
    let golden_comp = Bytes::from(durable_record(4, 0, 5, &comp_body, None));
    let mut r_comp = Replica::new(config(&[0]), [disk[0].clone(), golden_comp], T0).unwrap();
    assert_eq!(r_comp.commit_index(), 1);
    drain(&mut r_comp);

    // Rejections on Durable v4: v3, critical flags, bad CRC, ext_len > remaining, body_len > remaining, unknown kind.
    let bad_v3 = Bytes::from(durable_record(3, 0, 1, &1u64.to_le_bytes(), None));
    let bad_crit = Bytes::from(durable_record(4, 0x10, 1, &1u64.to_le_bytes(), None));
    let mut bad_crc = durable_record(4, 0, 1, &1u64.to_le_bytes(), None);
    bad_crc[3] ^= 0x01;
    let mut bad_ext = durable_record(4, DURABLE_FLAG_HAS_EXT, 1, &1u64.to_le_bytes(), Some(b"x"));
    let ext_pos = bad_ext.len() - 3;
    bad_ext[ext_pos..ext_pos + 2].copy_from_slice(&100u16.to_le_bytes());
    // Recompute CRC so failure comes from ext_len bounds rather than BadChecksum.
    let mut cov = bad_ext[0..4].to_vec();
    cov.extend_from_slice(&bad_ext[8..]);
    bad_ext[4..8].copy_from_slice(&crc32c_sw(&cov).to_le_bytes());

    let mut bad_body_len = durable_record(4, 0, 1, &1u64.to_le_bytes(), None);
    bad_body_len[9..13].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut cov2 = bad_body_len[0..4].to_vec();
    cov2.extend_from_slice(&bad_body_len[8..]);
    bad_body_len[4..8].copy_from_slice(&crc32c_sw(&cov2).to_le_bytes());

    let bad_kind = Bytes::from(durable_record(4, 0, 250, &1u64.to_le_bytes(), None));

    for bad in
        [bad_v3, bad_crit, Bytes::from(bad_crc), Bytes::from(bad_ext), Bytes::from(bad_body_len), bad_kind]
    {
        assert_eq!(Replica::new(config(&[0]), [bad], T0).err(), Some(Error::CorruptRecord { index: 0 }));
    }
}

#[test]
fn core_state_v7_and_frozen_golden_binary_fixtures() {
    let golden_wire: &[u8] = include_bytes!("golden/wire_v5_packet.bin");
    let golden_durable: &[u8] = include_bytes!("golden/durable_v4_incarnation.bin");
    let golden_core_state: &[u8] = include_bytes!("golden/core_state_v7.bin");

    let (mut r_net, _net_disk) = started(0, &[0, 1, 2]);
    let w = r_net.wire_cluster_id();
    let wire_pkt = wire_packet(hdr(0x00, w, 1, 0, 1), None, &sub_msg(8, 0, &read_query_body(1, 10)));
    assert_eq!(wire_pkt.as_slice(), golden_wire, "Wire v5 golden bytes drifted");
    let wire_actions = send_bytes(&mut r_net, golden_wire.to_vec());
    assert_eq!(r_net.metrics().messages_rejected, 0);
    assert!(wire_actions.iter().any(|a| matches!(a, Action::Send(o) if o.to == NodeId(1))));

    let dur_inc = durable_record(4, 0, 1, &1u64.to_le_bytes(), None);
    assert_eq!(dur_inc.as_slice(), golden_durable, "Durable v4 golden bytes drifted");

    let mut r = Replica::bootstrap(config(&[0]), T0).unwrap();
    let mut disk = Vec::new();
    settle(&mut r, &mut disk);
    let restarted = Replica::new(
        config(&[0]),
        [disk[0].clone(), Bytes::from_static(include_bytes!("golden/durable_v4_incarnation.bin"))],
        T0,
    )
    .unwrap();
    assert_eq!(restarted.incarnation(), 2);
    r.propose(T0, Bytes::from_static(b"golden-core-state")).unwrap();
    settle(&mut r, &mut disk);
    let cs = r.core_state();
    assert_eq!(cs[0], 7, "CoreState v7");
    assert_eq!(cs.as_ref(), golden_core_state, "CoreState v7 golden bytes drifted");
    assert_eq!(
        r.compact(T0, Slot(0), Bytes::from_static(include_bytes!("golden/core_state_v7.bin"))),
        Ok(())
    );
}
