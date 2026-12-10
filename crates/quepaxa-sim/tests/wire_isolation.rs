//! Targeted M1 regression test: replicas configured with different `max_message_bytes`
//! derive distinct `wire_cluster_id`s and cannot cross-talk.

use bytes::Bytes;
use quepaxa::{Action, Config, Input, NodeId, Replica, Timestamp, peek_header};

fn flush_local(r: &mut Replica, now: Timestamp) -> Vec<(NodeId, Bytes)> {
    let mut sent = Vec::new();
    let mut actions = Vec::new();
    loop {
        actions.clear();
        r.poll_actions(&mut actions);
        if actions.is_empty() {
            break;
        }
        let mut persisted = Vec::new();
        for a in actions.drain(..) {
            match a {
                Action::Send(o) => sent.push((o.to, o.frame.into_bytes())),
                Action::Persist { id, then, .. } => {
                    for o in then {
                        sent.push((o.to, o.frame.into_bytes()));
                    }
                    persisted.push(id);
                }
                _ => {}
            }
        }
        for id in persisted {
            r.handle(now, Input::Persisted(id)).unwrap();
        }
    }
    sent
}

fn make_config(node: u32, max_message_bytes: u32) -> Config {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut cfg = Config::new(*b"m1-max-msg-bytes", NodeId(node), members, [node as u8 + 1; 32]);
    cfg.max_batch_bytes = 4096;
    cfg.max_message_bytes = max_message_bytes;
    cfg
}

fn exchange_rounds(
    r0: &mut Replica,
    r1: &mut Replica,
    mut out0: Vec<(NodeId, Bytes)>,
    mut out1: Vec<(NodeId, Bytes)>,
) {
    for round in 0..8u64 {
        let ts = Timestamp(100 + round * 50_000_000);
        let mut next0 = Vec::new();
        let mut next1 = Vec::new();
        for (to, pkt) in out0.drain(..) {
            if to == NodeId(1) {
                r1.handle(ts, Input::Message(pkt)).unwrap();
                next1.extend(flush_local(r1, ts));
            }
        }
        for (to, pkt) in out1.drain(..) {
            if to == NodeId(0) {
                r0.handle(ts, Input::Message(pkt)).unwrap();
                next0.extend(flush_local(r0, ts));
            }
        }
        r0.handle_timeout(ts).unwrap();
        r1.handle_timeout(ts).unwrap();
        next0.extend(flush_local(r0, ts));
        next1.extend(flush_local(r1, ts));
        out0 = next0;
        out1 = next1;
    }
}

#[test]
fn different_max_message_bytes_isolate_wire_cluster_id_and_prevent_cross_talk() {
    let mut r0 = Replica::bootstrap(make_config(0, 2 * 4096 + 1024), Timestamp(0)).unwrap();
    let mut r1 = Replica::bootstrap(make_config(1, 16 << 20), Timestamp(0)).unwrap();
    let _ = flush_local(&mut r0, Timestamp(1));
    let _ = flush_local(&mut r1, Timestamp(1));

    r0.propose(Timestamp(10), Bytes::from_static(b"from-r0")).unwrap();
    r1.propose(Timestamp(10), Bytes::from_static(b"from-r1")).unwrap();
    let out0 = flush_local(&mut r0, Timestamp(10));
    let out1 = flush_local(&mut r1, Timestamp(10));

    let hdr0 = out0.iter().find_map(|(_, pkt)| peek_header(pkt)).expect("r0 must emit a Wire v5 packet");
    let hdr1 = out1.iter().find_map(|(_, pkt)| peek_header(pkt)).expect("r1 must emit a Wire v5 packet");

    assert_eq!(&hdr0.cluster_id[..8], b"m1-max-m");
    assert_eq!(&hdr1.cluster_id[..8], &hdr0.cluster_id[..8]);
    assert_ne!(
        hdr0.cluster_id, hdr1.cluster_id,
        "distinct max_message_bytes must derive distinct wire_cluster_id"
    );

    exchange_rounds(&mut r0, &mut r1, out0, out1);
    assert_eq!(r0.commit_index(), 0, "mismatched replicas must not cross-talk or commit");
    assert_eq!(r1.commit_index(), 0, "mismatched replicas must not cross-talk or commit");

    // Control: identical max_message_bytes share wire_cluster_id and commit with a 2-of-3 quorum.
    let mut c0 = Replica::bootstrap(make_config(0, 16 << 20), Timestamp(0)).unwrap();
    let mut c1 = Replica::bootstrap(make_config(1, 16 << 20), Timestamp(0)).unwrap();
    let _ = flush_local(&mut c0, Timestamp(1));
    let _ = flush_local(&mut c1, Timestamp(1));

    c0.propose(Timestamp(10), Bytes::from_static(b"from-c0")).unwrap();
    let cout0 = flush_local(&mut c0, Timestamp(10));
    let cout1 = flush_local(&mut c1, Timestamp(10));
    let chdr0 = cout0.iter().find_map(|(_, pkt)| peek_header(pkt)).expect("c0 wire packet");
    assert_eq!(chdr0.cluster_id, hdr1.cluster_id);

    exchange_rounds(&mut c0, &mut c1, cout0, cout1);
    assert!(c0.commit_index() >= 1 && c1.commit_index() >= 1, "matching replicas must commit");
}
