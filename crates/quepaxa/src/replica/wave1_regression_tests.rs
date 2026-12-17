//! Wave 1 regression & property tests reproducing and guarding the 4 core wire/protocol
//! root causes:
//! 1. [P0] Delayed `RecordReply` across proposer restart causing G1 split-brain.
//! 2. [P1] Non-member (observer) proposals larger than `inline_batch_bytes` stalling forever.
//! 3. [P2] Locally generated `ForwardAck` / `RttProbe` control packets exceeding `max_message_bytes`.
//! 4. [P3] Recovery probes never terminating after shrinking to a singleton voter.

use alloc::collections::{BTreeSet, VecDeque};
use alloc::vec;
use alloc::vec::Vec;
use bytes::Bytes;
use core::time::Duration;
use proptest::prelude::*;

use super::*;
use crate::api::{Action, Config, Input, Outbound, PersistMode, PlacementConfig};
use crate::batch::{self, Entry, Item, Kind};
use crate::codec::{Body, DecodedPacket, Envelope, Message, WireCtx, decode_fast, reply_proposal};
use crate::proposal::{LEADER_PRIORITY, Proposal, ValueKey};
use crate::types::{NodeId, ProposalId, Slot, Timestamp};

const MS: u64 = 1_000_000;

fn wire_ctx(r: &Replica) -> WireCtx {
    let cfg = r.cfg.as_config();
    WireCtx {
        cluster_id: cfg.wire_cluster_id(),
        max_message_bytes: cfg.max_message_bytes,
        max_value_bytes: cfg.max_batch_bytes,
    }
}

fn env_msg(ctx: &WireCtx, from: u32, to: u32, inc: u64, body: Body) -> Bytes {
    let env = Envelope {
        cluster_id: ctx.cluster_id,
        from: NodeId(from),
        to: NodeId(to),
        commit_index: 0,
        from_incarnation: inc,
        broadcast: false,
    };
    Message { env, body }.encode_frame().to_bytes()
}

fn drain_and_persist(
    r: &mut Replica,
    disk: &mut Vec<Bytes>,
    now: Timestamp,
) -> (Vec<Outbound>, Vec<(Slot, Bytes)>) {
    let (mut out, mut sends, mut commits) = (Vec::new(), Vec::new(), Vec::new());
    loop {
        out.clear();
        r.poll_actions(&mut out);
        if out.is_empty() {
            break;
        }
        let mut persisted = Vec::new();
        for a in out.drain(..) {
            match a {
                Action::Send(o) => sends.push(o),
                Action::Persist { id, mode, records, then } => {
                    if mode == PersistMode::Replace {
                        disk.clear();
                    }
                    disk.extend(records.into_iter().map(|f| f.to_bytes()));
                    persisted.push(id);
                    sends.extend(then);
                }
                Action::Commit { slot, entries } => {
                    commits.extend(entries.into_iter().map(|e| (slot, e.payload)));
                }
                _ => {}
            }
        }
        for id in persisted {
            r.handle(now, Input::Persisted(id)).unwrap();
        }
    }
    (sends, commits)
}

fn decode_all(frame: &crate::frame::Frame, ctx: &WireCtx) -> Vec<(Envelope, Body)> {
    let bytes = frame.to_bytes();
    match decode_fast(&bytes, ctx).expect("valid wire packet") {
        DecodedPacket::Empty => Vec::new(),
        DecodedPacket::One(env, body) => vec![(env, body)],
        DecodedPacket::Many(p) => p.bodies.into_iter().map(|b| (p.env, b)).collect(),
    }
}

fn app_item(origin: u32, id: u64, payload: &'static [u8]) -> Item {
    Item {
        entry: Entry {
            origin: NodeId(origin),
            incarnation: 1,
            id: ProposalId(id),
            payload: Bytes::from_static(payload),
        },
        kind: Kind::App,
    }
}

fn make_inline_proposal(origin: u32, seq: u64, prio: u64, payload: &'static [u8]) -> Proposal {
    let mut b = batch::Builder::new(4096);
    b.push(app_item(origin, seq, payload));
    Proposal {
        priority: prio,
        key: ValueKey { origin: NodeId(origin), incarnation: 1, seq },
        value: batch::encode(&b.take()),
    }
}

/// Exact 5-voter Codex P0 G1 agreement regression: delayed step-5 `RecordReply` from a
/// proposer's previous incarnation must never advance a restarted proposer to step 6.
#[test]
fn p0_delayed_record_reply_across_proposer_restart_never_causes_split_brain() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
    let mk_cfg = |id: u32| {
        let mut c = Config::new([7; 16], NodeId(id), members.clone(), [id as u8 + 1; 32]);
        c.leader_order = vec![NodeId(2), NodeId(0), NodeId(1), NodeId(3), NodeId(4)];
        c
    };
    let mut disks: Vec<Vec<Bytes>> = (0..5).map(|_| Vec::new()).collect();
    let mut replicas: Vec<Replica> =
        (0..5).map(|i| Replica::bootstrap(mk_cfg(i as u32), Timestamp(0)).unwrap()).collect();
    for i in 0..5 {
        drain_and_persist(&mut replicas[i], &mut disks[i], Timestamp(0));
    }
    let ctx = wire_ctx(&replicas[0]);
    let send_req = |from: &Replica, to: u32, step: u32, prop: &Proposal| {
        env_msg(
            &ctx,
            from.me.0,
            to,
            from.incarnation,
            Body::RecordRequest { slot: Slot(0), step, proposal: prop.clone() },
        )
    };

    let p_low = make_inline_proposal(0, 1, 10, b"L_low");
    let p_l = make_inline_proposal(0, 2, 100, b"L");
    let p_m = make_inline_proposal(1, 3, 200, b"M");
    let p_h = make_inline_proposal(2, 4, LEADER_PRIORITY, b"H");
    let p_e_low = make_inline_proposal(4, 5, 20, b"E_low");

    for &(src, dst, prop) in
        &[(1usize, 0u32, &p_l), (0, 1, &p_m), (0, 2, &p_h), (0, 3, &p_low), (0, 4, &p_e_low)]
    {
        let pkt = send_req(&replicas[src], dst, 4, prop);
        replicas[dst as usize].handle(Timestamp(10), Input::Message(pkt)).unwrap();
        drain_and_persist(&mut replicas[dst as usize], &mut disks[dst as usize], Timestamp(10));
    }

    // D(3) records A's step-5 L, then B's (incarnation 1) step-5 M; capture delayed D->B reply.
    let a_s5 = send_req(&replicas[0], 3, 5, &p_l);
    replicas[3].handle(Timestamp(20), Input::Message(a_s5)).unwrap();
    drain_and_persist(&mut replicas[3], &mut disks[3], Timestamp(20));

    let b_s5_inc1 = send_req(&replicas[1], 3, 5, &p_m);
    replicas[3].handle(Timestamp(21), Input::Message(b_s5_inc1)).unwrap();
    let (d_replies, _) = drain_and_persist(&mut replicas[3], &mut disks[3], Timestamp(21));
    let delayed_d_to_b = d_replies
        .into_iter()
        .find(|o| {
            o.to == NodeId(1)
                && decode_all(&o.frame, &ctx)
                    .iter()
                    .any(|(_, b)| matches!(b, Body::RecordReply { slot: Slot(0), req_step: 5, .. }))
        })
        .expect("D emits step-5 RecordReply to B")
        .frame
        .to_bytes();

    // E(4) decides M at step 6 on quorum {A(0), D(3), E(4)}; C(2) advances to step 5 with H.
    for step in [5u32, 6] {
        for &(src, dst) in &[(4usize, 0u32), (4, 3), (0, 4)] {
            let pkt = send_req(&replicas[src], dst, step, &p_m);
            replicas[dst as usize].handle(Timestamp(30 + u64::from(step)), Input::Message(pkt)).unwrap();
            drain_and_persist(
                &mut replicas[dst as usize],
                &mut disks[dst as usize],
                Timestamp(30 + u64::from(step)),
            );
        }
    }
    let c_s5 = send_req(&replicas[0], 2, 5, &p_h);
    replicas[2].handle(Timestamp(35), Input::Message(c_s5)).unwrap();
    drain_and_persist(&mut replicas[2], &mut disks[2], Timestamp(35));

    // Crash B(1) before step-5 persists locally and restart B at incarnation 2.
    let mut b_restarted = Replica::new(mk_cfg(1), disks[1].iter().cloned(), Timestamp(50)).unwrap();
    assert_eq!(b_restarted.incarnation, 2);
    drain_and_persist(&mut b_restarted, &mut disks[1], Timestamp(50));
    b_restarted.propose(Timestamp(51), Bytes::from_static(b"B_new")).unwrap();
    drain_and_persist(&mut b_restarted, &mut disks[1], Timestamp(51));
    let t = Timestamp(50 + 5_000 * MS);
    b_restarted.handle_timeout(t).unwrap();
    let (b_sends, _) = drain_and_persist(&mut b_restarted, &mut disks[1], t);
    let b_s4_to_c = b_sends
        .into_iter()
        .find(|o| {
            o.to == NodeId(2)
                && decode_all(&o.frame, &ctx)
                    .iter()
                    .any(|(_, b)| matches!(b, Body::RecordRequest { slot: Slot(0), step: 4, .. }))
        })
        .expect("restarted B sends step-4 RecordRequest to C");

    replicas[2].handle(t, Input::Message(b_s4_to_c.frame.to_bytes())).unwrap();
    let (c_replies, _) = drain_and_persist(&mut replicas[2], &mut disks[2], t);
    let c_ahead = c_replies
        .into_iter()
        .find(|o| {
            o.to == NodeId(1)
                && decode_all(&o.frame, &ctx)
                    .iter()
                    .any(|(_, b)| matches!(b, Body::RecordReply { slot: Slot(0), req_step: 4, step: 5, .. }))
        })
        .expect("C replies to B with step=5, first=H");

    b_restarted.handle(t, Input::Message(c_ahead.frame.to_bytes())).unwrap();
    let (b_s5_sends, _) = drain_and_persist(&mut b_restarted, &mut disks[1], t);
    let b_s5_to_c = b_s5_sends
        .into_iter()
        .find(|o| {
            o.to == NodeId(2)
                && decode_all(&o.frame, &ctx)
                    .iter()
                    .any(|(_, b)| matches!(b, Body::RecordRequest { slot: Slot(0), step: 5, .. }))
        })
        .expect("B sends step-5 H to C");

    replicas[2].handle(t, Input::Message(b_s5_to_c.frame.to_bytes())).unwrap();
    let (c_s5_rep, _) = drain_and_persist(&mut replicas[2], &mut disks[2], t);
    for o in c_s5_rep.into_iter().filter(|o| o.to == NodeId(1)) {
        b_restarted.handle(t, Input::Message(o.frame.to_bytes())).unwrap();
    }
    drain_and_persist(&mut b_restarted, &mut disks[1], t);

    // Deliver D's delayed incarnation-1 step-5 reply; B must ignore it and stay at step 5.
    b_restarted.handle(t, Input::Message(delayed_d_to_b)).unwrap();
    let (b_after, mut b_commits) = drain_and_persist(&mut b_restarted, &mut disks[1], t);
    for o in b_after.into_iter().filter(|o| o.to == NodeId(2) || o.to == NodeId(3)) {
        let dst = o.to.0 as usize;
        replicas[dst].handle(t, Input::Message(o.frame.to_bytes())).unwrap();
        let (reps, _) = drain_and_persist(&mut replicas[dst], &mut disks[dst], t);
        for r in reps.into_iter().filter(|r| r.to == NodeId(1)) {
            b_restarted.handle(t, Input::Message(r.frame.to_bytes())).unwrap();
            b_commits.extend(drain_and_persist(&mut b_restarted, &mut disks[1], t).1);
        }
    }
    assert!(
        !b_commits.iter().any(|(s, payload)| *s == Slot(0) && payload.as_ref() == b"H"),
        "G1 VIOLATION: restarted B decided H while E decided M! commits={b_commits:?}"
    );
    assert_eq!(b_restarted.proposers.get(&Slot(0)).map(|a| a.prop.step()), Some(5));
}

#[test]
fn p1_non_member_observer_large_proposal_above_inline_threshold_commits() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut disks: Vec<Vec<Bytes>> = (0..4).map(|_| Vec::new()).collect();
    let mut replicas: Vec<Replica> = (0..4)
        .map(|id| {
            let mut cfg = Config::new([9; 16], NodeId(id as u32), members.clone(), [id as u8 + 1; 32]);
            if id == 3 {
                cfg.follow_interval = Some(Duration::from_millis(20));
            }
            Replica::bootstrap(cfg, Timestamp(0)).unwrap()
        })
        .collect();
    let mut wire = VecDeque::new();
    for i in 0..4 {
        wire.extend(drain_and_persist(&mut replicas[i], &mut disks[i], Timestamp(0)).0);
    }

    let payload = Bytes::from(vec![0xAB; 2048]);
    replicas[3].propose(Timestamp(10 * MS), payload.clone()).unwrap();
    wire.extend(drain_and_persist(&mut replicas[3], &mut disks[3], Timestamp(10 * MS)).0);

    let (mut committed, mut now) = (false, Timestamp(10 * MS));
    for _ in 0..60 {
        while let Some(o) = wire.pop_front() {
            let dst = o.to.0 as usize;
            replicas[dst].handle(now, Input::Message(o.frame.to_bytes())).unwrap();
            let (s, c) = drain_and_persist(&mut replicas[dst], &mut disks[dst], now);
            wire.extend(s);
            committed |= c.iter().any(|(_, p)| p == &payload);
        }
        if committed {
            break;
        }
        now = Timestamp(now.0 + 25 * MS);
        for i in 0..4 {
            replicas[i].handle_timeout(now).unwrap();
            let (s, c) = drain_and_persist(&mut replicas[i], &mut disks[i], now);
            wire.extend(s);
            committed |= c.iter().any(|(_, p)| p == &payload);
        }
    }
    assert!(committed, "observer payload above inline_batch_bytes must commit, not stall forever");
}

#[test]
fn p2_control_messages_forward_ack_and_rtt_probe_never_exceed_max_message_bytes() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut cfg0 = Config::new([11; 16], NodeId(0), members, [1; 32]);
    cfg0.max_batch_bytes = 64;
    cfg0.inline_batch_bytes = 64;
    cfg0.max_message_bytes = 1152;
    cfg0.max_outstanding_bytes = Some(65536);
    let mut r0 = Replica::bootstrap(cfg0, Timestamp(0)).unwrap();
    let mut d0 = Vec::new();
    drain_and_persist(&mut r0, &mut d0, Timestamp(0));
    let ctx0 = wire_ctx(&r0);

    for seq in 1u64..=140 {
        let mut b = batch::Builder::new(64);
        b.push(app_item(1, seq, b"x"));
        let pkt = env_msg(&ctx0, 1, 0, 1, Body::Forward { seq, batch: batch::encode(&b.take()) });
        r0.handle(Timestamp(10), Input::Message(pkt)).unwrap();
        drain_and_persist(&mut r0, &mut d0, Timestamp(10));
    }
    let flush_at = Timestamp(10 + 500 * MS);
    r0.handle_timeout(flush_at).unwrap();
    let (sends, _) = drain_and_persist(&mut r0, &mut d0, flush_at);
    let mut acked = 0usize;
    for o in &sends {
        assert!(o.frame.to_bytes().len() <= ctx0.max_message_bytes as usize);
        for (_, body) in decode_all(&o.frame, &ctx0) {
            if let Body::ForwardAck { seqs } = body {
                acked += seqs.len();
            }
        }
    }
    assert!(acked >= 130, "all coalesced forwards should be acked across chunks (got {acked})");

    let big_members: Vec<NodeId> = (0..330).map(NodeId).collect();
    let mut cfg_big = Config::new([12; 16], NodeId(0), big_members, [2; 32]);
    cfg_big.max_batch_bytes = 1400;
    cfg_big.max_message_bytes = 3824;
    cfg_big.placement = Some(PlacementConfig::default());
    let mut r_big = Replica::bootstrap(cfg_big, Timestamp(0)).unwrap();
    let mut d_big = Vec::new();
    drain_and_persist(&mut r_big, &mut d_big, Timestamp(0));
    let ctx_big = wire_ctx(&r_big);
    r_big.placement.as_mut().unwrap().record_writes(Timestamp(1), &[app_item(0, 1, b"w")]);

    let t1 = Timestamp(2_000 * MS);
    r_big.handle_timeout(t1).unwrap();
    let (probes1, _) = drain_and_persist(&mut r_big, &mut d_big, t1);
    let sent_ts = probes1
        .iter()
        .flat_map(|o| decode_all(&o.frame, &ctx_big))
        .find_map(|(_, b)| match b {
            Body::RttProbe { sent, .. } => Some(sent),
            _ => None,
        })
        .expect("round 1 emits RttProbe");
    for peer in 1u32..330 {
        let pkt = env_msg(&ctx_big, peer, 0, 1, Body::RttReply { incarnation: 1, sent: sent_ts });
        r_big.handle(Timestamp(t1.0 + 5 * MS), Input::Message(pkt)).unwrap();
    }
    drain_and_persist(&mut r_big, &mut d_big, Timestamp(t1.0 + 5 * MS));

    let mut seen = BTreeSet::new();
    for round in 1u64..=2 {
        let tr = Timestamp(t1.0 + round * 2_000 * MS);
        r_big.placement.as_mut().unwrap().record_writes(tr, &[app_item(0, round + 1, b"w")]);
        r_big.handle_timeout(tr).unwrap();
        let (probes, _) = drain_and_persist(&mut r_big, &mut d_big, tr);
        assert!(!probes.is_empty());
        for o in &probes {
            assert!(o.frame.to_bytes().len() <= ctx_big.max_message_bytes as usize);
            for (_, body) in decode_all(&o.frame, &ctx_big) {
                if let Body::RttProbe { table, .. } = body {
                    seen.extend(table.into_iter().map(|(n, _)| n));
                }
            }
        }
    }
    assert_eq!(seen.len(), 329, "rotating RttProbe window must gossip all 329 peers across rounds");
}

#[test]
fn p3_singleton_shrink_recovery_probe_completes_immediately_on_restart() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mk_cfg = |id: u32| Config::new([13; 16], NodeId(id), members.clone(), [id as u8 + 1; 32]);
    let mut disks: Vec<Vec<Bytes>> = (0..3).map(|_| Vec::new()).collect();
    let mut replicas: Vec<Replica> =
        (0..3).map(|i| Replica::bootstrap(mk_cfg(i as u32), Timestamp(0)).unwrap()).collect();
    let mut wire = VecDeque::new();
    for i in 0..3 {
        wire.extend(drain_and_persist(&mut replicas[i], &mut disks[i], Timestamp(0)).0);
    }

    replicas[0].propose_reconfiguration(Timestamp(10 * MS), vec![NodeId(0)], vec![NodeId(0)]).unwrap();
    wire.extend(drain_and_persist(&mut replicas[0], &mut disks[0], Timestamp(10 * MS)).0);

    let mut now = Timestamp(10 * MS);
    for round in 0..80 {
        while let Some(o) = wire.pop_front() {
            let dst = o.to.0 as usize;
            replicas[dst].handle(now, Input::Message(o.frame.to_bytes())).unwrap();
            wire.extend(drain_and_persist(&mut replicas[dst], &mut disks[dst], now).0);
        }
        if replicas[0].members().into_iter().map(|m| m.id).collect::<Vec<_>>() == [NodeId(0)] {
            break;
        }
        now = Timestamp(now.0 + 10 * MS);
        let _ = replicas[0].propose(now, Bytes::from(alloc::format!("pad-{round}")));
        wire.extend(drain_and_persist(&mut replicas[0], &mut disks[0], now).0);
    }
    assert_eq!(replicas[0].members().into_iter().map(|m| m.id).collect::<Vec<_>>(), vec![NodeId(0)]);

    let mut restarted =
        Replica::new(mk_cfg(0), disks[0].iter().cloned(), Timestamp(now.0 + 100 * MS)).unwrap();
    let (sends, _) = drain_and_persist(&mut restarted, &mut disks[0], Timestamp(now.0 + 100 * MS));
    assert!(restarted.is_idle(), "singleton voter must finish recovery immediately (sends={})", sends.len());
}

proptest! {
    #[test]
    fn prop_stale_req_incarnation_record_reply_never_advances_or_decides(
        stale_inc in (0u64..1000).prop_filter("must differ from active incarnation 1", |&i| i != 1),
        reply_step in 4u32..12,
    ) {
        let members = vec![NodeId(0), NodeId(1), NodeId(2)];
        let cfg = Config::new([14; 16], NodeId(0), members, [1; 32]);
        let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        let mut disk = Vec::new();
        drain_and_persist(&mut r, &mut disk, Timestamp(0));
        let ctx = wire_ctx(&r);
        r.propose(Timestamp(1), Bytes::from_static(b"v")).unwrap();
        drain_and_persist(&mut r, &mut disk, Timestamp(1));
        let own = r.proposers[&Slot(0)].prop.request_for(NodeId(1)).unwrap().clone();
        let first = Some(reply_proposal(&own, own.key));
        for peer in [1u32, 2] {
            let body = Body::RecordReply {
                slot: Slot(0),
                req_incarnation: stale_inc,
                req_step: 4,
                step: reply_step,
                first: first.clone(),
                prev_agg: first.clone(),
            };
            r.handle(Timestamp(2), Input::Message(env_msg(&ctx, peer, 0, 1, body))).unwrap();
            drain_and_persist(&mut r, &mut disk, Timestamp(2));
        }
        prop_assert!(!r.log_state.contains_decided(Slot(0)));
        prop_assert_eq!(r.proposers.get(&Slot(0)).map(|a| a.prop.step()), Some(4));
    }
}
