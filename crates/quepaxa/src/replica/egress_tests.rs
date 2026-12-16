//! Bytes the leader sends per slot, by message kind, as issue #172 moves them.

use alloc::collections::{BTreeMap, VecDeque};

use super::*;
use crate::api::{Config, Input, Outbound};
use bytes::Bytes;

const CLUSTER: [u8; 16] = [3; 16];

fn wire() -> WireCtx {
    WireCtx { cluster_id: CLUSTER, max_message_bytes: 16 << 20, max_value_bytes: 1 << 20 }
}

fn kind(body: &Body) -> &'static str {
    match body {
        Body::RecordRequest { .. } => "RecordRequest",
        Body::RecordReply { .. } => "RecordReply",
        Body::Decided { .. } => "Decided",
        Body::CatchUp { .. } => "CatchUp",
        Body::Entries { .. } => "Entries",
        Body::Forward { .. } => "Forward",
        Body::ForwardAck { .. } => "ForwardAck",
        Body::Compacted { .. } => "Compacted",
        Body::ReadQuery { .. } => "ReadQuery",
        Body::ReadReply { .. } => "ReadReply",
        Body::RttProbe { .. } => "RttProbe",
        Body::RttReply { .. } => "RttReply",
        Body::Data { .. } => "Data",
        Body::Fetch { .. } => "Fetch",
    }
}

/// `n` replicas on a network that delivers everything in order and acknowledges every
/// persist at once; time stands still, so no timer fires.
struct Net {
    rs: Vec<Replica>,
    /// Bytes and messages sent by replica 0 (the leader), by kind.
    leader_egress: BTreeMap<&'static str, (usize, usize)>,
}

impl Net {
    fn new(n: u32) -> Self {
        Self::with_inline_limit(n, u32::MAX)
    }

    fn with_inline_limit(n: u32, inline_batch_bytes: u32) -> Self {
        let rs = (0..n)
            .map(|id| {
                let mut cfg =
                    Config::new(CLUSTER, NodeId(id), (0..n).map(NodeId).collect(), [id as u8 + 1; 32]);
                cfg.inline_batch_bytes = inline_batch_bytes;
                Replica::bootstrap(cfg, Timestamp(0)).unwrap()
            })
            .collect();
        let mut net = Self { rs, leader_egress: BTreeMap::new() };
        net.run();
        net.leader_egress.clear();
        net
    }

    fn run(&mut self) {
        let mut queue = VecDeque::new();
        let mut out = Vec::new();
        loop {
            for i in 0..self.rs.len() {
                self.rs[i].poll_actions(&mut out);
                for a in out.drain(..) {
                    let sends = match a {
                        Action::Send(o) => alloc::vec![o],
                        Action::Persist { id, then, .. } => {
                            queue.push_back((i, Input::Persisted(id)));
                            then
                        }
                        _ => continue,
                    };
                    for o in sends {
                        let bytes = o.frame.to_bytes();
                        if i == 0 {
                            let w = WireCtx { cluster_id: self.rs[0].wire_cluster_id(), ..wire() };
                            let pkt = crate::codec::Packet::decode(&bytes, &w).unwrap();
                            if pkt.bodies.len() == 1 {
                                let e = self.leader_egress.entry(kind(&pkt.bodies[0])).or_default();
                                e.0 += bytes.len();
                                e.1 += 1;
                            } else {
                                for body in &pkt.bodies {
                                    let e = self.leader_egress.entry(kind(body)).or_default();
                                    e.0 += bytes.len();
                                    e.1 += 1;
                                }
                            }
                        }
                        queue.push_back((o.to.0 as usize, Input::Message(bytes)));
                    }
                }
            }
            let Some((to, input)) = queue.pop_front() else { return };
            self.rs[to].handle(Timestamp(0), input).unwrap();
        }
    }
}

/// Leader egress per slot carrying a slot value of `v` bytes: each of the n−1 others gets one
/// `RecordRequest` (38 wire v4 header, 6 sub-header, 8 slot, 4 step, 28 head, 4 value length, then v) and
/// one `Decided` naming the value by key (38, 6, 8, 28), so (n−1)(168 + v).
/// The `ForwardAck` to the origin (38 header, 6 sub-header, 4 and 8 per forward it acknowledges) is rate-limited (`ack_every`), so it is not per
/// slot: with time standing still only the first slot sends one, and the last slot is the one
/// measured.
fn expected(n: usize, v: usize) -> BTreeMap<&'static str, (usize, usize)> {
    BTreeMap::from([("Decided", ((n - 1) * 92, n - 1)), ("RecordRequest", ((n - 1) * (100 + v), n - 1))])
}

#[test]
fn leader_egress_bytes_per_slot() {
    const SLOTS: usize = 4;
    for n in [3, 5] {
        for payload in [17, 64 << 10] {
            let mut net = Net::new(n as u32);
            let mut per_slot = BTreeMap::new();
            for s in 0..SLOTS {
                let committed = net.rs[0].emitted_index();
                // One forwarded chunk per slot, from a follower origin.
                net.rs[1].propose(Timestamp(0), Bytes::from(alloc::vec![s as u8; payload])).unwrap();
                net.run();
                assert_eq!(net.rs[0].emitted_index(), committed + 1, "n={n} payload={payload}: one slot");
                per_slot = core::mem::take(&mut net.leader_egress);
            }
            // The slot value is one batch of one entry: 4-byte count + 25-byte entry header.
            let v = 29 + payload;
            assert_eq!(per_slot, expected(n, v), "n={n} payload={payload}");
            let total: usize = per_slot.values().map(|(b, _)| b).sum();
            assert_eq!(total, (n - 1) * (192 + v), "n={n} payload={payload}");
        }
    }
}

/// Phase 2 (#172): with `inline_batch_bytes` below a forwarded chunk's encoded size, the origin
/// broadcasts `Data` directly to every member and the leader's slot value carries only a 33-byte
/// `ENTRY_REF` item (`v_ref = 4 + 33 = 37`). Leader egress per slot drops to `(n - 1) * (152 + 37)`
/// regardless of payload size, with zero fetches when `Data` arrives in order. Chunks at or below
/// `inline_batch_bytes` stay inline.
#[test]
fn leader_egress_bytes_per_slot_with_references() {
    const SLOTS: usize = 4;
    const INLINE_LIMIT: u32 = 1024;
    const V_REF: usize = 4 + 33;
    for n in [3, 5] {
        for payload in [17, 4 << 10, 64 << 10] {
            let mut net = Net::with_inline_limit(n as u32, INLINE_LIMIT);
            let mut per_slot = BTreeMap::new();
            for s in 0..SLOTS {
                let committed = net.rs[0].emitted_index();
                net.rs[1].propose(Timestamp(0), Bytes::from(alloc::vec![s as u8; payload])).unwrap();
                net.run();
                assert_eq!(net.rs[0].emitted_index(), committed + 1, "n={n} payload={payload}: one slot");
                per_slot = core::mem::take(&mut net.leader_egress);
            }
            let v_inline = 29 + payload;
            let by_ref = v_inline > INLINE_LIMIT as usize;
            let v_slot = if by_ref { V_REF } else { v_inline };
            assert_eq!(per_slot, expected(n, v_slot), "n={n} payload={payload}");
            let total: usize = per_slot.values().map(|(b, _)| b).sum();
            assert_eq!(total, (n - 1) * (192 + v_slot), "n={n} payload={payload}");
            let expected_data_sent = if by_ref { (SLOTS * (n - 1)) as u64 } else { 0 };
            assert_eq!(net.rs[1].metrics().data_sent, expected_data_sent, "n={n} payload={payload}");
            for r in &net.rs {
                assert_eq!(r.metrics().fetches, 0, "n={n} payload={payload}");
            }
        }
    }
}

fn collect_outbound(r: &mut Replica) -> Vec<Outbound> {
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    out.into_iter()
        .flat_map(|a| match a {
            Action::Send(o) => alloc::vec![o],
            Action::Persist { then, .. } => then,
            _ => alloc::vec![],
        })
        .collect()
}

fn persist_all_sync(r: &mut Replica, now: Timestamp) -> Vec<Outbound> {
    let mut out = Vec::new();
    let mut sent = Vec::new();
    loop {
        r.poll_actions(&mut out);
        if out.is_empty() {
            break;
        }
        let mut ids = Vec::new();
        for a in out.drain(..) {
            match a {
                Action::Send(o) => sent.push(o),
                Action::Persist { id, then, .. } => {
                    sent.extend(then);
                    ids.push(id);
                }
                _ => {}
            }
        }
        for id in ids {
            r.handle(now, Input::Persisted(id)).unwrap();
        }
    }
    sent
}

#[test]
fn send_requests_broadcast_vs_unicast_and_nine_node_spill() {
    use crate::codec::peek_header;
    use crate::proposal::Proposal;
    use crate::proposer::{ProposerRole, SlotProposer};

    // 1) Leader step 4 resend after self already replied: still broadcasts (FLAG_BROADCAST == true).
    let mut leader = Replica::bootstrap(
        Config::new(CLUSTER, NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [1; 32]),
        Timestamp(0),
    )
    .unwrap();
    persist_all_sync(&mut leader, Timestamp(0));
    leader.propose(Timestamp(1), Bytes::from_static(b"l")).unwrap();
    let first_sends = persist_all_sync(&mut leader, Timestamp(1));
    assert_eq!(first_sends.len(), 2);
    assert!(first_sends.iter().all(|o| peek_header(&o.frame.to_bytes()).unwrap().is_broadcast()));
    leader.send_requests(Slot(0), true);
    let resent = collect_outbound(&mut leader);
    assert_eq!(resent.len(), 2);
    assert!(resent.iter().all(|o| peek_header(&o.frame.to_bytes()).unwrap().is_broadcast()));

    // 2) Phase 1 (step 5): identical proposal across peers must use broadcast framing.
    let mut r_step5 = Replica::bootstrap(
        Config::new(CLUSTER, NodeId(1), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [2; 32]),
        Timestamp(0),
    )
    .unwrap();
    persist_all_sync(&mut r_step5, Timestamp(0));
    let p_a = crate::replica::tests::proposal(10, 0, 1);
    let p_b = crate::replica::tests::proposal(20, 2, 2);
    let mut prop = SlotProposer::new(
        alloc::vec![NodeId(0), NodeId(1), NodeId(2)],
        ProposerRole::Follower,
        p_a.clone(),
        &mut r_step5.rng,
    );
    let _ = prop.on_reply(
        NodeId(0),
        crate::proposer::Reply { req_step: 4, step: 4, first: Some(p_a.clone()), prev_agg: None },
        &mut r_step5.rng,
    );
    let _ = prop.on_reply(
        NodeId(1),
        crate::proposer::Reply { req_step: 4, step: 4, first: Some(p_b), prev_agg: None },
        &mut r_step5.rng,
    );
    assert_eq!(prop.step(), 5);
    r_step5.proposers.insert(
        Slot(0),
        Active {
            prop,
            batch: 0,
            phase: ProposerPhase::WaitingContent,
            started: Timestamp(1),
            holder: None,
            holders: BTreeMap::new(),
        },
    );
    r_step5.send_requests(Slot(0), false);
    let step5_sends = collect_outbound(&mut r_step5);
    assert_eq!(step5_sends.len(), 2);
    assert!(step5_sends.iter().all(|o| peek_header(&o.frame.to_bytes()).unwrap().is_broadcast()));

    // 3) Follower step 4 resend with a single unanswered remote peer (2-node cluster):
    // randomized phase-0 step must stay unicast (FLAG_BROADCAST == false).
    let mut follower = Replica::bootstrap(
        Config::new(CLUSTER, NodeId(1), alloc::vec![NodeId(0), NodeId(1)], [3; 32]),
        Timestamp(0),
    )
    .unwrap();
    persist_all_sync(&mut follower, Timestamp(0));
    let f_prop = SlotProposer::new(
        alloc::vec![NodeId(0), NodeId(1)],
        ProposerRole::Follower,
        Proposal { priority: 0, key: p_a.key, value: p_a.value },
        &mut follower.rng,
    );
    follower.proposers.insert(
        Slot(0),
        Active {
            prop: f_prop,
            batch: 0,
            phase: ProposerPhase::WaitingContent,
            started: Timestamp(1),
            holder: None,
            holders: BTreeMap::new(),
        },
    );
    follower.send_requests(Slot(0), true);
    let unicast = collect_outbound(&mut follower);
    assert_eq!(unicast.len(), 1);
    assert!(!peek_header(&unicast[0].frame.to_bytes()).unwrap().is_broadcast());

    // 4) 9-node cluster (> 8 stack_peers slots): leader step 4 spills to heap_peers without panicking.
    let members9: Vec<NodeId> = (0..9).map(NodeId).collect();
    let mut leader9 =
        Replica::bootstrap(Config::new(CLUSTER, NodeId(0), members9, [9; 32]), Timestamp(0)).unwrap();
    persist_all_sync(&mut leader9, Timestamp(0));
    leader9.propose(Timestamp(1), Bytes::from_static(b"nine")).unwrap();
    let sends9 = persist_all_sync(&mut leader9, Timestamp(1));
    assert_eq!(sends9.len(), 8);
    assert!(sends9.iter().all(|o| peek_header(&o.frame.to_bytes()).unwrap().is_broadcast()));
}
