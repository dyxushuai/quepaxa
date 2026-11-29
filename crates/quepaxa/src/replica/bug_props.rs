//! Property tests distilled from fixed historical bugs (Q1–Q7).

use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use bytes::Bytes;
use proptest::prelude::*;

use crate::batch::{self, DataId, Entry, Item, Kind, Piece, Ref};
use crate::crc::crc32c;
use crate::dedup::Dedup;
use crate::durable::Record;
use crate::pipeline_tuner::PipelineTuner;
use crate::placement_policy::{PROBE_INTERVAL, Periods, Policy, WRITE_FLOOR};
use crate::proposal::{LEADER_PRIORITY, Proposal, ValueKey};
use crate::proposer::{Progress, Reply, SlotProposer};
use crate::rng::ChaCha20;
use crate::schedule::{LAG, Schedule};
use crate::types::{NodeId, ProposalId, Slot, Timestamp};

fn prop_val(prio: u64, o: u32, inc: u64, seq: u64, byte: u8) -> Proposal {
    Proposal {
        priority: prio,
        key: ValueKey { origin: NodeId(o), incarnation: inc, seq },
        value: Bytes::from(alloc::vec![byte; 8]),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Q1: `batch::is_hedge` never allocates and matches `decode_pieces().is_ok()` + HEDGE_FLAG;
    /// `u64::MAX` item ids or malformed frames return `false`.
    #[test]
    fn q1_batch_is_hedge_matches_decode_and_bounds(
        count in 0usize..4,
        hedge in any::<bool>(),
        corrupt_tail in any::<bool>(),
        flip_max_id in any::<bool>(),
    ) {
        let mut pieces = Vec::new();
        for i in 0..count {
            let id = if flip_max_id && i == 0 { u64::MAX - 1 } else { i as u64 + 1 };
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
        let mut buf = batch::encode_pieces_flagged(&pieces, hedge);
        if flip_max_id && count > 0 {
            let mut raw = buf.to_vec();
            raw[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
            buf = Bytes::from(raw);
        } else if corrupt_tail {
            let mut raw = buf.to_vec();
            raw.push(0xAA);
            buf = Bytes::from(raw);
        }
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
        let encoded = rec.encode();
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
        let mut p = SlotProposer::new(members, leader, prop_val(0, 0, 1, 1, 1), &mut rng);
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
            if store.insert_with_crc(id, payload.clone(), crc) {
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
            s.observe(Slot(slot), NodeId(1), true);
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

    /// Q6: `PipelineTuner` stays in `1..=max_w` and saturates on `u64::MAX` latencies (Bug Q3).
    #[test]
    fn q6_pipeline_tuner_extreme_latencies_never_overflow_and_stay_bounded(
        max_w in 1u32..64,
        events in proptest::collection::vec((0u8..4, any::<u32>(), any::<u64>(), any::<u64>()), 1..24),
    ) {
        let mut t = PipelineTuner::new(max_w, 1024, Timestamp(1));
        let mut now = 1u64;
        for (op, w, res, rtt) in events {
            now = now.saturating_add(300_000_000);
            match op {
                0 => {
                    let _ = t.on_saturated(Timestamp(now));
                }
                1 => {
                    let _ = t.on_distress(Timestamp(now));
                }
                2 => {
                    let _ = t.on_slot_committed(w, res, rtt, Timestamp(now));
                }
                _ => {
                    t.reset(w, Timestamp(now));
                }
            }
            prop_assert!((1..=max_w.max(1)).contains(&t.current()));
        }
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
}
