//! Extra M1 audit regression tests (kept separate from `audit_regressions.rs` for 500-LOC cap).

mod common;

use std::collections::VecDeque;

use bytes::Bytes;
use common::{T0, config, drain, msg, settle};
use quepaxa::{Action, Input, NodeId, Replica, peek_header};

const SUB_KIND_RECORD_REQUEST: u8 = 1;
const SUB_KIND_FORWARD: u8 = 6;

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

fn wire_v5_pkt(cluster_id: [u8; 16], from: u32, to: u32, inc: u64, kind: u8, body: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(56 + body.len());
    out.extend_from_slice(b"QP");
    out.push(5);
    out.push(0);
    out.extend_from_slice(&[0u8; 4]);
    out.extend_from_slice(&cluster_id);
    out.extend_from_slice(&from.to_le_bytes());
    out.extend_from_slice(&to.to_le_bytes());
    out.extend_from_slice(&0u64.to_le_bytes());
    out.extend_from_slice(&inc.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.push(kind);
    out.push(0);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    let mut covered = Vec::with_capacity(out.len() - 4);
    covered.extend_from_slice(&out[0..4]);
    covered.extend_from_slice(&out[8..]);
    out[4..8].copy_from_slice(&crc32c_sw(&covered).to_le_bytes());
    Bytes::from(out)
}

fn encode_app_batch(origin: u32, inc: u64, seq: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(29 + payload.len());
    out.extend_from_slice(&1u32.to_le_bytes()); // count
    out.extend_from_slice(&origin.to_le_bytes());
    out.extend_from_slice(&inc.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.push(0); // ENTRY_APP
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

fn send_record_request_pkt(
    cluster_id: [u8; 16],
    from: u32,
    to: u32,
    slot: u64,
    seq: u64,
    payload: &[u8],
) -> Bytes {
    let val = encode_app_batch(from, 1, seq, payload);
    let mut body = Vec::new();
    body.extend_from_slice(&slot.to_le_bytes());
    body.extend_from_slice(&4u32.to_le_bytes()); // step
    body.extend_from_slice(&9u64.to_le_bytes()); // non-leader priority
    body.extend_from_slice(&from.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes()); // inc
    body.extend_from_slice(&seq.to_le_bytes());
    body.extend_from_slice(&(val.len() as u32).to_le_bytes());
    body.extend_from_slice(&val);
    wire_v5_pkt(cluster_id, from, to, 1, SUB_KIND_RECORD_REQUEST, &body)
}

fn run_cluster(rs: &mut [Replica], disks: &mut [Vec<Bytes>]) {
    let mut q = VecDeque::new();
    for (i, r) in rs.iter_mut().enumerate() {
        for a in drain(r) {
            match a {
                Action::Persist { id, records, then, mode } => {
                    if mode.is_replace() {
                        disks[i].clear();
                    }
                    disks[i].extend(records.into_iter().map(|f| f.into_bytes()));
                    for o in then {
                        q.push_back(msg(o));
                    }
                    q.push_back((i, Input::Persisted(id)));
                }
                Action::Send(o) => q.push_back(msg(o)),
                _ => {}
            }
        }
    }
    while let Some((idx, inp)) = q.pop_front() {
        rs[idx].handle(T0, inp).unwrap();
        for a in drain(&mut rs[idx]) {
            match a {
                Action::Persist { id, records, then, mode } => {
                    if mode.is_replace() {
                        disks[idx].clear();
                    }
                    disks[idx].extend(records.into_iter().map(|f| f.into_bytes()));
                    for o in then {
                        q.push_back(msg(o));
                    }
                    q.push_back((idx, Input::Persisted(id)));
                }
                Action::Send(o) => q.push_back(msg(o)),
                _ => {}
            }
        }
    }
}

#[test]
fn occupied_slot_takeover_initializes_follower_without_reservation_or_leader_priority() {
    let mut r = Replica::bootstrap(config(&[0, 1, 2]), T0).unwrap();
    settle(&mut r, &mut Vec::new());

    // Populate slot 0's register via peer 1's RecordRequest so slot 0 is occupied while n0 leads.
    let pkt = send_record_request_pkt(r.wire_cluster_id(), 1, 0, 0, 0, b"occupied");
    r.handle(T0, Input::Message(pkt)).unwrap();
    let mut pre_actions = drain(&mut r);
    for a in pre_actions.drain(..) {
        if let Action::Persist { id, records, .. } = a {
            assert!(records.iter().all(|rec| rec.head().get(8) != Some(&3)));
            r.handle(T0, Input::Persisted(id)).unwrap();
            let _ = drain(&mut r);
        }
    }

    // Stalled-slot takeover must start n0 as Follower: no Reservation record, priority != u64::MAX.
    let due = r.next_deadline().expect("stalled timer armed for occupied slot 0");
    r.handle_timeout(due).unwrap();
    let actions = drain(&mut r);
    let mut reqs = 0;
    for a in actions {
        match a {
            Action::Persist { records, .. } => {
                assert!(
                    records.iter().all(|rec| rec.head().get(8) != Some(&3)),
                    "occupied-slot Follower must not write Record::Reservation"
                );
            }
            Action::Send(o) => {
                let raw = o.frame.to_bytes();
                let hdr = peek_header(&raw).unwrap();
                if hdr.msg_count == 1 && raw.len() >= 76 && raw[50] == SUB_KIND_RECORD_REQUEST {
                    let prio = u64::from_le_bytes(raw[68..76].try_into().unwrap());
                    assert_ne!(prio, u64::MAX, "occupied slot must not use LEADER_PRIORITY");
                    reqs += 1;
                }
            }
            _ => {}
        }
    }
    assert!(reqs >= 1, "takeover must emit RecordRequest(s) as Follower");
}

#[test]
fn incoming_forward_respects_max_outstanding_bytes_cap() {
    let mut rs: Vec<Replica> = (0..3)
        .map(|i| {
            let mut c = config(&[0, 1, 2]);
            c.id = NodeId(i);
            c.max_batch_bytes = 128;
            c.max_message_bytes = 4096;
            c.max_in_flight_slots = 1;
            c.max_outstanding_bytes = Some(160);
            Replica::bootstrap(c, T0).unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); 3];
    run_cluster(&mut rs, &mut disks);
    let wid = rs[0].wire_cluster_id();
    let mk_fwd = |from: u32, seq: u64, fill: u8| {
        let batch = encode_app_batch(from, 1, seq, &[fill; 70]); // weight = 29 + 70 = 99 B
        let mut body = Vec::new();
        body.extend_from_slice(&seq.to_le_bytes());
        body.extend_from_slice(&(batch.len() as u32).to_le_bytes());
        body.extend_from_slice(&batch);
        wire_v5_pkt(wid, from, 0, 1, SUB_KIND_FORWARD, &body)
    };

    // Occupy the single in-flight slot on n0 without delivering peer replies yet.
    rs[0].propose(T0, Bytes::from_static(b"slot0")).unwrap();
    let mut held = Vec::new();
    for a in drain(&mut rs[0]) {
        if let Action::Persist { id, records, then, .. } = a {
            disks[0].extend(records.into_iter().map(|f| f.into_bytes()));
            held.extend(then);
            rs[0].handle(T0, Input::Persisted(id)).unwrap();
            held.extend(drain(&mut rs[0]).into_iter().filter_map(|x| match x {
                Action::Send(o) => Some(o),
                _ => None,
            }));
        }
    }

    // First forward (99B <= 160B) enters `pending`; second (99B + 99B > 160B) is rejected.
    rs[0].handle(T0, Input::Message(mk_fwd(1, 0, b'a'))).unwrap();
    let _ = drain(&mut rs[0]);
    rs[0].handle(T0, Input::Message(mk_fwd(2, 0, b'b'))).unwrap();
    let _ = drain(&mut rs[0]);

    // Deliver slot 0 requests to peers and drain the cluster: only forward 1 (`b'a'`) commits.
    let mut commits = Vec::new();
    let collect_commits = |rs: &mut [Replica], disks: &mut [Vec<Bytes>], out: &mut Vec<Vec<u8>>| {
        let mut q = VecDeque::new();
        for (i, r) in rs.iter_mut().enumerate() {
            for a in drain(r) {
                match a {
                    Action::Persist { id, records, then, .. } => {
                        disks[i].extend(records.into_iter().map(|f| f.into_bytes()));
                        for o in then {
                            q.push_back(msg(o));
                        }
                        q.push_back((i, Input::Persisted(id)));
                    }
                    Action::Send(o) => q.push_back(msg(o)),
                    Action::Commit { entries, .. } if i == 0 => {
                        out.extend(entries.into_iter().map(|e| e.payload.to_vec()));
                    }
                    _ => {}
                }
            }
        }
        while let Some((idx, inp)) = q.pop_front() {
            rs[idx].handle(T0, inp).unwrap();
            for a in drain(&mut rs[idx]) {
                match a {
                    Action::Persist { id, records, then, .. } => {
                        disks[idx].extend(records.into_iter().map(|f| f.into_bytes()));
                        for o in then {
                            q.push_back(msg(o));
                        }
                        q.push_back((idx, Input::Persisted(id)));
                    }
                    Action::Send(o) => q.push_back(msg(o)),
                    Action::Commit { entries, .. } if idx == 0 => {
                        out.extend(entries.into_iter().map(|e| e.payload.to_vec()));
                    }
                    _ => {}
                }
            }
        }
    };
    for o in held {
        rs[o.to.0 as usize].handle(T0, Input::Message(o.frame.into_bytes())).unwrap();
    }
    collect_commits(&mut rs, &mut disks, &mut commits);
    assert!(commits.contains(&vec![b'a'; 70]), "first forward within cap must commit");
    assert!(!commits.contains(&vec![b'b'; 70]), "second forward over cap must not be admitted");

    // Once queued bytes have drained, re-sending forward 2 is accepted and commits.
    rs[0].handle(T0, Input::Message(mk_fwd(2, 0, b'b'))).unwrap();
    collect_commits(&mut rs, &mut disks, &mut commits);
    assert!(commits.contains(&vec![b'b'; 70]), "after drain, forward 2 must commit");
}

#[test]
fn quiet_cluster_one_slot_catch_up_after_out_of_window_decided() {
    let mut rs: Vec<Replica> = (0..3)
        .map(|i| {
            let mut c = config(&[0, 1, 2]);
            c.id = NodeId(i);
            c.max_in_flight_slots = 4;
            c.max_batch_bytes = 4096;
            c.max_message_bytes = 16 * 1024;
            Replica::bootstrap(c, T0).unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); 3];
    run_cluster(&mut rs, &mut disks);

    let deliver_01 = |rs: &mut [Replica], disks: &mut [Vec<Bytes>]| {
        let mut q = VecDeque::new();
        for (i, r) in rs.iter_mut().enumerate().take(2) {
            for a in drain(r) {
                match a {
                    Action::Persist { id, records, then, .. } => {
                        disks[i].extend(records.into_iter().map(|f| f.into_bytes()));
                        for o in then {
                            if o.to != NodeId(2) {
                                q.push_back(msg(o));
                            }
                        }
                        q.push_back((i, Input::Persisted(id)));
                    }
                    Action::Send(o) if o.to != NodeId(2) => q.push_back(msg(o)),
                    _ => {}
                }
            }
        }
        while let Some((idx, inp)) = q.pop_front() {
            rs[idx].handle(T0, inp).unwrap();
            for a in drain(&mut rs[idx]) {
                match a {
                    Action::Persist { id, records, then, .. } => {
                        disks[idx].extend(records.into_iter().map(|f| f.into_bytes()));
                        for o in then {
                            if o.to != NodeId(2) {
                                q.push_back(msg(o));
                            }
                        }
                        q.push_back((idx, Input::Persisted(id)));
                    }
                    Action::Send(o) if o.to != NodeId(2) => q.push_back(msg(o)),
                    _ => {}
                }
            }
        }
    };
    for s in 0..25 {
        rs[0].propose(T0, Bytes::from(format!("s{s}"))).unwrap();
        deliver_01(&mut rs, &mut disks);
    }
    assert_eq!(rs[0].commit_index(), 25);
    assert_eq!(rs[2].commit_index(), 0);

    rs[0].propose(T0, Bytes::from_static(b"final")).unwrap();
    let mut q = VecDeque::new();
    let mut to_n2 = Vec::new();
    for (i, r) in rs.iter_mut().enumerate().take(2) {
        for a in drain(r) {
            match a {
                Action::Persist { id, records, then, .. } => {
                    disks[i].extend(records.into_iter().map(|f| f.into_bytes()));
                    for o in then {
                        if o.to == NodeId(2) {
                            to_n2.push(o);
                        } else {
                            q.push_back(msg(o));
                        }
                    }
                    q.push_back((i, Input::Persisted(id)));
                }
                Action::Send(o) => {
                    if o.to == NodeId(2) {
                        to_n2.push(o);
                    } else {
                        q.push_back(msg(o));
                    }
                }
                _ => {}
            }
        }
    }
    while let Some((idx, inp)) = q.pop_front() {
        rs[idx].handle(T0, inp).unwrap();
        for a in drain(&mut rs[idx]) {
            match a {
                Action::Persist { id, records, then, .. } => {
                    disks[idx].extend(records.into_iter().map(|f| f.into_bytes()));
                    for o in then {
                        if o.to == NodeId(2) {
                            to_n2.push(o);
                        } else {
                            q.push_back(msg(o));
                        }
                    }
                    q.push_back((idx, Input::Persisted(id)));
                }
                Action::Send(o) => {
                    if o.to == NodeId(2) {
                        to_n2.push(o);
                    } else {
                        q.push_back(msg(o));
                    }
                }
                _ => {}
            }
        }
    }
    assert_eq!(rs[0].commit_index(), 26);

    for o in to_n2 {
        rs[2].handle(T0, Input::Message(o.frame.into_bytes())).unwrap();
        for a in drain(&mut rs[2]) {
            if let Action::Send(s) = a {
                rs[s.to.0 as usize].handle(T0, Input::Message(s.frame.into_bytes())).unwrap();
                let _ = drain(&mut rs[s.to.0 as usize]);
            }
        }
    }
    run_cluster(&mut rs, &mut disks);
    if rs[2].commit_index() < 26 {
        let due = rs[2].next_deadline().expect("quiet catch-up deadline must be armed");
        rs[2].handle_timeout(due).unwrap();
        run_cluster(&mut rs, &mut disks);
    }
    assert_eq!(rs[2].commit_index(), 26);
    assert_eq!(rs[2].emitted_index(), 26);
}
