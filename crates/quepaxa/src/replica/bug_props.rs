//! Property tests distilled from fixed historical bugs (Q1–Q7).

use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use bytes::Bytes;
use proptest::prelude::*;

use crate::api::{Action, Config, Input};
use crate::batch::{self, DataId, Entry, Item, Kind, Piece, Ref};
use crate::codec::{Body, Envelope, Message, WireCtx, reply_proposal};
use crate::crc::crc32c;
use crate::dedup::Dedup;
use crate::durable::Record;
use crate::pipeline_tuner::PipelineTuner;
use crate::proposal::{LEADER_PRIORITY, Proposal, ValueKey};
use crate::proposer::{Progress, ProposerRole, Reply, SlotProposer};
use crate::replica::Replica;
use crate::replica::placement::{PROBE_INTERVAL, Periods, Policy, WRITE_FLOOR};
use crate::replica::tests::{data_id, from_peer, replica_as};
use crate::rng::ChaCha20;
use crate::schedule::{BatchKind, LAG, Schedule};
use crate::types::{MAX_SLOT, NodeId, ProposalId, Slot, Timestamp};

fn prop_val(prio: u64, o: u32, inc: u64, seq: u64, byte: u8) -> Proposal {
    Proposal {
        priority: prio,
        key: ValueKey { origin: NodeId(o), incarnation: inc, seq },
        value: Bytes::from(alloc::vec![byte; 8]),
    }
}

fn mk_chunk(origin: u32, seq: u64, fill: u8) -> (DataId, Bytes, Ref) {
    let entry = Entry {
        origin: NodeId(origin),
        incarnation: 1,
        id: ProposalId(seq),
        payload: Bytes::from(alloc::vec![fill; 70]),
    };
    let bytes = batch::encode(&[Item { entry, kind: Kind::App }]);
    let id = data_id(origin, seq);
    let rf = Ref { id, len: bytes.len() as u32, crc: crc32c(&bytes) };
    (id, bytes, rf)
}

fn drain_persists(r: &mut Replica, out: &mut Vec<Action>, now: Timestamp) {
    let mut i = 0;
    while i < out.len() {
        if let Action::Persist { id, .. } = out[i] {
            r.handle(now, Input::Persisted(id)).unwrap();
            r.poll_actions(out);
        }
        i += 1;
    }
}

fn decode_fetches(out: &[Action]) -> Vec<(Slot, Vec<DataId>)> {
    let wire = WireCtx {
        cluster_id: super::tests::r_wire_id(),
        max_message_bytes: 1 << 20,
        max_value_bytes: 1 << 19,
    };
    out.iter()
        .filter_map(|a| match a {
            Action::Send(o) => Some(crate::codec::Packet::decode(&o.frame.to_bytes(), &wire).ok()?.bodies),
            _ => None,
        })
        .flatten()
        .filter_map(|b| match b {
            Body::Fetch { slot, ids } => Some((slot, ids)),
            _ => None,
        })
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Q1/Q-4: `batch::is_hedge` never allocates and matches `decode_pieces().is_ok()` + HEDGE_FLAG;
    /// `u64::MAX` item ids, bad tags, or `ENTRY_REF` payload length mutations return `false`.
    #[test]
    fn q1_batch_is_hedge_matches_decode_and_bounds(
        count in 0usize..4,
        hedge in any::<bool>(),
        mutation in 0u8..7,
        bad_tag in 4u8..=255,
        bad_ref_len in prop_oneof![0u32..8, 9u32..24],
    ) {
        let mut pieces = Vec::new();
        for i in 0..count {
            let id = i as u64 + 1;
            if i % 2 == 0 {
                pieces.push(Piece::Entry(Item {
                    entry: Entry {
                        origin: NodeId(i as u32),
                        incarnation: 1,
                        id: ProposalId(id),
                        payload: Bytes::from_static(b"abc"),
                    },
                    kind: Kind::App,
                }));
            } else {
                pieces.push(Piece::Ref(Ref {
                    id: DataId { origin: NodeId(i as u32), incarnation: 1, seq: id },
                    len: 3,
                    crc: crc32c(b"abc"),
                }));
            }
        }
        let encode = |ps: &[Piece]| {
            if hedge { batch::encode_hedged_pieces(ps) } else { batch::encode_pieces(ps) }
        };
        let ref_offset = encode(&pieces).len();
        pieces.push(Piece::Ref(Ref {
            id: DataId { origin: NodeId(9), incarnation: 1, seq: 99 },
            len: 3,
            crc: crc32c(b"abc"),
        }));
        let mut raw = encode(&pieces).to_vec();
        match mutation {
            1 => raw[16..24].copy_from_slice(&u64::MAX.to_le_bytes()),
            2 => raw.push(0xAA),
            3 => raw[ref_offset + 20] = bad_tag,
            4 => {
                raw[ref_offset + 21..ref_offset + 25].copy_from_slice(&bad_ref_len.to_le_bytes());
                raw.truncate(ref_offset + 25);
                raw.extend(core::iter::repeat_n(0u8, bad_ref_len as usize));
            }
            5 => raw[ref_offset + 21..ref_offset + 25].copy_from_slice(&(bad_ref_len.max(9)).to_le_bytes()),
            6 => {
                // Clear HAS_REFS_FLAG (bit 30) on a batch that carries an ENTRY_REF.
                let hdr = u32::from_le_bytes(raw[..4].try_into().unwrap()) & !(1 << 30);
                raw[..4].copy_from_slice(&hdr.to_le_bytes());
            }
            _ => {}
        }
        let buf = Bytes::from(raw);
        let decoded_ok = batch::decode_pieces(&buf).is_ok();
        let flagged = (u32::from_le_bytes(buf[..4].try_into().unwrap()) & (1 << 31)) != 0;
        prop_assert_eq!(batch::is_hedge(&buf), decoded_ok && flagged);
    }

    /// Q1: `Record` encode/decode round-trips cleanly and rejects single-bit CRC flips or truncation.
    #[test]
    fn q1_durable_record_roundtrip_and_tamper_rejection(
        inc in 0u64..u64::MAX,
        slot in 0u64..1000,
        flip_idx in 0usize..32,
        truncate in 1usize..16,
    ) {
        let rec = Record::Decided {
            slot: Slot(slot),
            proposal: prop_val(LEADER_PRIORITY, 0, inc.max(1), slot, 7),
        };
        let encoded = rec.encode().into_bytes();
        prop_assert_eq!(Record::decode(&encoded), Ok(rec));

        let mut flipped = encoded.to_vec();
        let idx = flip_idx % flipped.len();
        flipped[idx] ^= 1;
        prop_assert!(Record::decode(&Bytes::from(flipped)).is_err());

        let cut = encoded.len().saturating_sub(truncate);
        prop_assert!(Record::decode(&encoded.slice(..cut)).is_err());
    }

    /// Q2: `SlotProposer` step never decreases and never uses `LEADER_PRIORITY` after step 4 (#172).
    #[test]
    fn q2_proposer_step_monotonic_and_h_restricted(
        leader in any::<bool>(),
        replies in proptest::collection::vec((0u32..3, 4u32..20, any::<u64>()), 1..16),
    ) {
        let members = alloc::vec![NodeId(0), NodeId(1), NodeId(2)];
        let mut rng = ChaCha20::new([7; 32]);
        let role = if leader { ProposerRole::Leader } else { ProposerRole::Follower };
        let mut p = SlotProposer::new(members, role, prop_val(0, 0, 1, 1, 1), &mut rng);
        for (from, step, prio) in replies {
            let before = p.step();
            if before > 4 {
                for (_, req) in p.requests() {
                    prop_assert_ne!(req.priority, LEADER_PRIORITY);
                }
            }
            let reply = Reply {
                req_step: before,
                step: step.max(before),
                first: Some(prop_val(prio, from, 1, 1, 1)),
                prev_agg: Some(prop_val(prio, from, 1, 1, 1)),
            };
            if matches!(p.on_reply(NodeId(from), reply, &mut rng), Progress::Decided(_)) {
                prop_assert!(p.step() >= before);
                break;
            }
            prop_assert!(p.step() >= before);
        }
    }

    /// Q3: `Dedup::first_time` is idempotent across any arrival permutation and compacts cleanly.
    #[test]
    fn q3_dedup_idempotent_under_reordering(
        ops in proptest::collection::vec((0u32..3, 1u64..4, 0u64..12), 1..40),
    ) {
        let mut dedup = Dedup::default();
        let mut model = BTreeSet::new();
        for (o, inc, id) in ops {
            let key = (NodeId(o), inc, id);
            let expected = model.insert(key);
            prop_assert_eq!(dedup.first_time(NodeId(o), inc, ProposalId(id)), expected);
        }
        let mut buf = Vec::new();
        dedup.encode(&mut buf);
        let bytes = Bytes::from(buf);
        let mut r = crate::codec::Reader::new(&bytes);
        let decoded = Dedup::decode(&mut r).unwrap();
        prop_assert_eq!(dedup, decoded);
    }

    /// Q3: `Store` never evicts pinned or kept batches on insert/trim/raise_floor and checks CRCs.
    #[test]
    fn q3_store_pinned_and_kept_batches_never_evicted(
        seqs in proptest::collection::vec((0u64..8, 1u64..10, any::<bool>(), any::<bool>()), 1..25),
    ) {
        let mut store = crate::content::Store::new(32);
        let mut pinned: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut kept: BTreeSet<u64> = BTreeSet::new();
        let mut floor = 0u64;
        for (seq, slot, keep, pin) in seqs {
            let id = DataId { origin: NodeId(0), incarnation: 1, seq };
            let payload = Bytes::from(alloc::vec![seq as u8; 20]);
            let crc = crc32c(&payload);
            if store.insert_with_crc(id, payload, crc) {
                if keep {
                    store.keep(id);
                    kept.insert(seq);
                }
                if pin && slot >= floor {
                    let rf = Ref { id, len: 20, crc };
                    let _ = store.pin(rf, Slot(slot));
                    pinned.insert((seq, slot));
                }
            }
            floor = floor.max(slot / 2);
            store.raise_floor(floor);
            for &s in &kept {
                let id = DataId { origin: NodeId(0), incarnation: 1, seq: s };
                prop_assert!(store.get(&id).is_some());
            }
            for &(s, ps) in &pinned {
                if ps >= floor {
                    let id = DataId { origin: NodeId(0), incarnation: 1, seq: s };
                    prop_assert!(store.get(&id).is_some());
                }
            }
        }
    }

    /// Q4: `Schedule` rejects stale-generation changes (#165) and keeps `hedged` neutral (#258).
    #[test]
    fn q4_schedule_stale_generation_and_hedge_invariants(
        bad_base in 1u64..10,
        hedged_misses in 1u64..20,
    ) {
        let m = alloc::vec![NodeId(0), NodeId(1), NodeId(2)];
        let mut s = Schedule::new(&m);
        prop_assert!(s.reconfigure(Slot(0), bad_base, alloc::vec![NodeId(1), NodeId(2), NodeId(0)]).is_none());
        let leader_before = s.leader(Slot(LAG + 10));
        for slot in 0..hedged_misses {
            s.observe(Slot(slot), NodeId(1), BatchKind::Hedged);
        }
        prop_assert_eq!(s.leader(Slot(LAG + hedged_misses + 1)), leader_before);
        prop_assert!(s.fits(hedged_misses));
    }

    /// Q5: `Policy` respects holds, exclusions, and move-in-flight invariants.
    #[test]
    fn q5_placement_policy_never_moves_excluded_or_below_write_floor(
        writes in 0u64..(WRITE_FLOOR * 2),
        costs in (1_000u128..100_000, 1_000u128..100_000, 1_000u128..100_000),
        rounds in 1u64..15,
    ) {
        let mut policy = Policy::new(Timestamp(1_000_000), NodeId(0));
        policy.on_order_applied(Timestamp(2_000_000), 20 * PROBE_INTERVAL, NodeId(1), NodeId(0), false);
        prop_assert!(policy.excluded(NodeId(1), Timestamp(3_000_000)));
        let order = [NodeId(0), NodeId(1), NodeId(2)];
        let c = [Some(costs.0), Some(costs.1), Some(costs.2)];
        let periods = Periods { sustain: 4 * PROBE_INTERVAL, hold: 20 * PROBE_INTERVAL };
        for r in 1..=rounds {
            let now = Timestamp(2_000_000 + r * PROBE_INTERVAL);
            if let Some(target) = policy.decide(now, periods, writes, Some((&order, &c))) {
                prop_assert!(writes >= WRITE_FLOOR);
                prop_assert!(!policy.excluded(target, now));
            }
        }
    }

    /// Q6/Q-3: `PipelineTuner` stays in `1..=max_w` under extreme latencies, `note_decided`,
    /// and `on_peer_commit` lags; out-of-order peer commits and bulk `Body::Data` envelopes
    /// never inject phantom stalls.
    #[test]
    fn q6_pipeline_tuner_extreme_latencies_never_overflow_and_stay_bounded(
        max_w in 1u32..64,
        events in proptest::collection::vec((0u8..6, any::<u32>(), any::<u64>(), any::<u64>()), 1..24),
        stale_delta in 1u64..10,
    ) {
        let mut t = PipelineTuner::new(max_w, 1024, Timestamp(1));
        let mut now = 1u64;
        for (op, w, res, rtt) in events {
            now = now.saturating_add(300_000_000);
            match op {
                0 => { let _ = t.on_saturated(Timestamp(now)); }
                1 => { let _ = t.on_distress(Timestamp(now)); }
                2 => { let _ = t.on_slot_committed(w, res, rtt, Timestamp(now)); }
                3 => t.note_decided(Slot(res % 1024), Timestamp(now)),
                4 => {
                    let _ = t.on_peer_commit(NodeId(w % 4), res, rtt, Timestamp(now), 500_000_000);
                }
                _ => t.reset(w, Timestamp(now)),
            }
            prop_assert!((1..=max_w.max(1)).contains(&t.current()));
        }
        // Out-of-order peer_committed within silence_limit must not inject a phantom stall.
        let mut t2 = PipelineTuner::new(8, 1 << 20, Timestamp(0));
        let mut ts = 0u64;
        for s in 0..12u64 {
            ts += 20_000_000;
            t2.note_decided(Slot(s), Timestamp(ts));
            let _ = t2.on_peer_commit(NodeId(1), s + 1, s + 1, Timestamp(ts), 500_000_000);
        }
        let lag_before = t2.max_peer_lag_ns();
        let stale = 12u64.saturating_sub(stale_delta);
        ts += 10_000_000;
        prop_assert_eq!(t2.on_peer_commit(NodeId(1), stale, 12, Timestamp(ts), 500_000_000), None);
        prop_assert_eq!(t2.max_peer_lag_ns(), lag_before);

        // Bulk-stream Body::Data with a stale commit_index must not feed PipelineTuner.
        let mut cfg = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [9; 32]);
        cfg.max_in_flight_slots = 8;
        cfg.tune_in_flight_slots = true;
        let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        drain_persists(&mut r, &mut out, Timestamp(0));
        r.log_state.seed_committed_for_test(10);
        if let Some(tn) = r.window.tuner_mut() {
            for s in 0..10u64 {
                tn.note_decided(Slot(s), Timestamp((s + 1) * 20_000_000));
            }
            let _ = tn.on_peer_commit(NodeId(1), 10, 10, Timestamp(200_000_000), 500_000_000);
        }
        let lag0 = r.window.tuner_mut().unwrap().max_peer_lag_ns();
        let stale_data = Message {
            env: Envelope {
                cluster_id: r.wire_cluster_id(),
                from: NodeId(1),
                to: NodeId(0),
                commit_index: 0,
                from_incarnation: 1,
                broadcast: false,
            },
            body: Body::Data { id: data_id(1, 77), bytes: batch::encode(&[]) },
        }
        .encode();
        r.handle(Timestamp(250_000_000), Input::Message(stale_data)).unwrap();
        prop_assert_eq!(r.window.tuner_mut().unwrap().max_peer_lag_ns(), lag0);
    }

    /// Q7: `Follow` never postpones `deadline` when `on_heard` sees a non-advancing
    /// unpolled peer, and `fire` always drops removed peers.
    #[test]
    fn q7_follow_preserves_poll_and_drops_removed_peers(
        ops in proptest::collection::vec((0u8..4, 0u32..4, any::<bool>()), 1..20),
    ) {
        let mut f = super::follow::Follow::default();
        let active = [NodeId(0), NodeId(1), NodeId(2)];
        let mut now = 1_000_000u64;
        f.arm(Timestamp(now), 1_000_000);
        for (op, peer, advanced) in ops {
            now = now.saturating_add(1_000_000);
            match op {
                0 => {
                    f.arm_if_idle(Timestamp(now), 1_000_000);
                    prop_assert!(f.deadline(true, 1_000_000).is_some());
                }
                1 => {
                    let before_due = f.deadline(true, 1_000_000);
                    let polled = f.fire(Timestamp(now), 1_000_000, true, &active);
                    if let Some(p) = polled {
                        prop_assert!(active.contains(&p));
                        // Non-advancing message from another peer leaves the in-flight poll due.
                        let unpolled = active.iter().copied().find(|&x| x != p).unwrap();
                        let expected_due = Timestamp(now).after(1_000_000);
                        let _ = before_due;
                        f.on_heard(unpolled, false, Timestamp(now + 10), 1_000_000);
                        prop_assert_eq!(f.deadline(true, 1_000_000), Some(expected_due));
                    }
                    if advanced {
                        f.on_heard(NodeId(peer), true, Timestamp(now + 20), 1_000_000);
                    }
                }
                2 => {
                    if let Some(t) = f.fire(Timestamp(now), 1_000_000, true, &active[..2]) {
                        prop_assert!(active[..2].contains(&t));
                    }
                }
                _ => {
                    f.stop();
                    prop_assert_eq!(f.deadline(true, 1_000_000), None);
                }
            }
        }
    }

    /// Q-1: `pending_forwards` preserves `Slot(MAX_SLOT)` across `retry_fetches` and
    /// `raise_floor_content`, compaction retains live fetches after stale parked slots clear,
    /// and `fetch_refs_after` upgrades send `in_flight.slot` rather than caller's `slot`.
    #[test]
    fn q1_fetch_slot_compaction_and_pending_forward_max_slot(
        stale_slot in 0u64..4,
        live_gap in 1u64..6,
        floor_extra in 0u64..3,
        seq in 1u64..50,
    ) {
        let live_slot = stale_slot + live_gap;
        let floor = stale_slot + 1 + floor_extra.min(live_gap - 1);
        let (id_pf, _, ref_pf) = mk_chunk(2, seq, 0x11);
        let (id_live, _, ref_live) = mk_chunk(2, seq + 100, 0x22);

        // 1. Staged forward keeps Slot(MAX_SLOT) across retry_fetches & raise_floor_content.
        let mut r = replica_as(0);
        let mut out = Vec::new();
        r.stage_forward(
            NodeId(2),
            seq,
            super::custody::ForwardTarget::Pending,
            alloc::vec![Piece::Ref(ref_pf)],
            &[ref_pf],
        );
        r.poll_actions(&mut out);
        prop_assert_eq!(r.custody.active_waiter_slot(id_pf), Some(Slot(MAX_SLOT)));
        prop_assert_eq!(r.custody.needed_data_slots().get(&id_pf).copied(), Some(Slot(MAX_SLOT)));
        prop_assert_eq!(r.custody.fetch_slot(id_pf), Some(Slot(MAX_SLOT)));
        out.clear();
        r.now = Timestamp(r.cfg.retransmit_interval_ns() * 2);
        r.retry_fetches();
        r.poll_actions(&mut out);
        prop_assert_eq!(r.custody.fetch_slot(id_pf), Some(Slot(MAX_SLOT)));
        prop_assert!(decode_fetches(&out).iter().all(|(s, _)| *s == Slot(MAX_SLOT)));
        r.raise_floor_content(floor);
        prop_assert_eq!(r.custody.fetch_slot(id_pf), Some(Slot(MAX_SLOT)));
        prop_assert_eq!(r.check_entries(), Ok(()));
        prop_assert_eq!(r.check_fetch_and_tuner(), Ok(()));

        // 2. Compaction preserves live fetch after stale parked slot clears, and fetch
        //    upgrades emit `in_flight.slot` rather than the caller's `slot` parameter.
        let mut r2 = replica_as(1);
        let p_live = Proposal {
            priority: 0,
            key: ValueKey { origin: NodeId(2), incarnation: 1, seq },
            value: batch::encode_pieces(&[Piece::Ref(ref_live)]),
        };
        r2.park_request(Slot(stale_slot), NodeId(2), 1, 4, p_live.clone(), &[ref_live]);
        r2.park_request(Slot(live_slot), NodeId(1), 1, 4, p_live, &[ref_live]);
        r2.custody.clear_parked_slot(Slot(stale_slot), |id| r2.entries.contains_ref(id));
        r2.raise_floor_content(floor);
        prop_assert_eq!(r2.custody.fetch_slot(id_live), Some(Slot(live_slot)));
        let p_pf = Proposal {
            priority: 0,
            key: ValueKey { origin: NodeId(2), incarnation: 1, seq: seq + 200 },
            value: batch::encode_pieces(&[Piece::Ref(ref_pf)]),
        };
        r2.park_request(Slot(live_slot), NodeId(2), 1, 4, p_pf, &[]);
        r2.fetch_refs_after(Slot(live_slot), NodeId(2), &[ref_pf], 10_000_000);
        r2.poll_actions(&mut out);
        out.clear();
        r2.fetch_refs_after(Slot(MAX_SLOT), NodeId(2), &[ref_pf], 0);
        r2.poll_actions(&mut out);
        let sent = decode_fetches(&out);
        prop_assert!(sent.iter().any(|(s, ids)| *s == Slot(live_slot) && ids.contains(&id_pf)));
    }

    /// Q-2: Proposer pin mismatch (CRC or length) removes the proposer, releases its local
    /// batch, and preserves entries invariant E6.
    #[test]
    fn q2_proposer_pin_mismatch_preserves_e6(
        seq in 1u64..100,
        wrong_len in any::<bool>(),
        crc_xor in 1u32..=u32::MAX,
    ) {
        let c = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [9; 32]);
        let mut r = Replica::bootstrap(c, Timestamp(0)).unwrap();
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        drain_persists(&mut r, &mut out, Timestamp(0));
        out.clear();

        r.propose(Timestamp(1), Bytes::from_static(b"own-op")).unwrap();
        r.poll_actions(&mut out);
        drain_persists(&mut r, &mut out, Timestamp(1));
        out.clear();
        let slot = Slot(0);
        let own_key = r.proposers.get(&slot).unwrap().prop.working().key;

        let id = data_id(1, seq);
        let stored = Bytes::from_static(b"held-bytes");
        r.custody.insert_test_batch(id, stored.clone());
        prop_assert!(r.custody.keep_test_batch(id));
        let bad_ref = Ref {
            id,
            len: if wrong_len { stored.len() as u32 + 1 } else { stored.len() as u32 },
            crc: if wrong_len { crc32c(&stored) } else { crc32c(&stored) ^ crc_xor },
        };
        let bad = Proposal {
            priority: 0,
            key: ValueKey { origin: NodeId(1), incarnation: 1, seq },
            value: batch::encode_pieces(&[Piece::Ref(bad_ref)]),
        };
        r.handle(
            Timestamp(2),
            from_peer(
                1,
                0,
                Body::RecordReply {
                    slot,
                    req_incarnation: 1,
                    req_step: 4,
                    step: 6,
                    first: Some(reply_proposal(&bad, own_key)),
                    prev_agg: None,
                },
            ),
        )
        .unwrap();
        r.poll_actions(&mut out);
        prop_assert!(!r.proposers.contains_key(&slot));
        prop_assert_eq!(r.check_entries(), Ok(()));
        prop_assert_eq!(r.check_fetch_and_tuner(), Ok(()));
    }

    /// Q-5: Multi-ref proposals survive arbitrary valid `Body::Data` arrival permutations
    /// interspersed with tampered frames (corrupt bytes, wrong length, `seq == u64::MAX`).
    #[test]
    fn q5_multi_ref_partial_data_permutations_and_tamper(
        n_refs in 2usize..=4,
        perm_seed in any::<u64>(),
        tamper_kind in 0u8..3,
    ) {
        let mut r = replica_as(1);
        let mut out = Vec::new();
        let chunks: Vec<_> = (0..n_refs).map(|i| mk_chunk(2, 10 + i as u64, (i + 1) as u8)).collect();
        let pieces: Vec<Piece> = chunks.iter().map(|(_, _, rf)| Piece::Ref(*rf)).collect();
        let key = ValueKey { origin: NodeId(2), incarnation: 1, seq: 10 };
        let prop = Proposal {
            priority: 0,
            key,
            value: batch::encode_pieces(&pieces),
        };
        r.handle(
            Timestamp(10),
            from_peer(2, 1, Body::RecordRequest { slot: Slot(0), step: 4, proposal: prop }),
        )
        .unwrap();
        r.poll_actions(&mut out);

        let mut order: Vec<usize> = (0..n_refs).collect();
        let mut rng = perm_seed | 1;
        for i in (1..n_refs).rev() {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            let j = (rng as usize) % (i + 1);
            order.swap(i, j);
        }
        for (pos, &idx) in order.iter().enumerate() {
            let (id, ref bytes, _) = chunks[idx];
            let rej_before = r.metrics().messages_rejected;
            let tampered = match tamper_kind {
                0 => {
                    let mut bad = bytes.to_vec();
                    bad[0] ^= 0xFF;
                    (id, Bytes::from(bad))
                }
                1 => (id, bytes.slice(..bytes.len() - 1)),
                _ => (DataId { origin: id.origin, incarnation: id.incarnation, seq: u64::MAX }, bytes.clone()),
            };
            r.handle(
                Timestamp(11 + pos as u64),
                from_peer(2, 1, Body::Data { id: tampered.0, bytes: tampered.1 }),
            )
            .unwrap();
            prop_assert_eq!(r.metrics().messages_rejected, rej_before + 1);
            prop_assert!(r.custody.fetch_slot(id).is_some());

            r.handle(Timestamp(20 + pos as u64), from_peer(2, 1, Body::Data { id, bytes: bytes.clone() }))
                .unwrap();
            r.poll_actions(&mut out);
            drain_persists(&mut r, &mut out, Timestamp(20 + pos as u64));
            prop_assert_eq!(r.custody.fetch_slot(id), None);
            if pos + 1 < n_refs {
                prop_assert!(r.custody.parked_value(Slot(0), key).is_some());
            }
        }
        prop_assert!(r.custody.parked_value(Slot(0), key).is_none());
        prop_assert_eq!(r.check_entries(), Ok(()));
        prop_assert_eq!(r.check_fetch_and_tuner(), Ok(()));
    }
}
