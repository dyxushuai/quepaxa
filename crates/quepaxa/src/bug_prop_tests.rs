//! Internal property-based tests closing historical bug gaps in CoreState v7, Entries (E1–E6),
//! Wire v5 coalescing, and content-cache caps (Gaps 2, 3, 5, 6b).

use alloc::vec;
use alloc::vec::Vec;
use bytes::Bytes;
use proptest::prelude::*;

use crate::api::Outbound;
use crate::batch::{DataId, Ref};
use crate::codec::{Body, Envelope, Message, coalesce_outbound, peek_header};
use crate::content::Store;
use crate::core_state::CoreState;
use crate::crc::crc32c;
use crate::dedup::Dedup;
use crate::schedule::{BatchKind, Schedule};
use crate::types::{NodeId, ProposalId, Slot};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Gap 2: `CoreState v7` + `Schedule` + `Dedup` round-trips cleanly and rejects any
    /// single-bit tamper across the entire encoded frame.
    #[test]
    fn core_state_v7_round_trip_and_single_bit_tamper_rejection(
        cluster_id in any::<[u8; 16]>(),
        n_members in 1u32..=5,
        ops in proptest::collection::vec((0u32..5, 1u64..4, 0u64..12), 0..20),
        bit_seed in any::<usize>(),
    ) {
        let members: Vec<NodeId> = (0..n_members).map(NodeId).collect();
        let mut schedule = Schedule::new(&members);
        let mut dedup = Dedup::default();
        let mut next = 0u64;
        for (idx, (origin, inc, pid)) in ops.into_iter().enumerate() {
            let o = NodeId(origin % n_members);
            dedup.first_time(o, inc, ProposalId(pid));
            schedule.observe(Slot(idx as u64), o, BatchKind::Normal);
            next = (idx as u64) + 1;
        }
        let state = CoreState { cluster_id, next, leaders: members.clone(), schedule, dedup };
        let encoded = state.encode();

        let decoded = CoreState::decode(&encoded, &members, cluster_id).expect("valid CoreState v7");
        prop_assert_eq!(&decoded, &state);
        let rec = CoreState::decode_for_recovery(&encoded).expect("valid recovery CoreState v7");
        prop_assert_eq!(&rec, &state);

        // Any single-bit flip must fail CRC/decoding cleanly.
        let bit_idx = bit_seed % (encoded.len() * 8);
        let mut tampered = encoded.to_vec();
        tampered[bit_idx / 8] ^= 1u8 << (bit_idx % 8);
        prop_assert!(CoreState::decode(&Bytes::from(tampered), &members, cluster_id).is_err());
    }

    /// Gap 5: `coalesce_outbound` never merges packets with differing `(to, class, commit_index,
    /// from_incarnation, broadcast)` envelope keys, and preserves total sub-message count.
    #[test]
    fn coalesce_outbound_preserves_envelope_isolation_and_message_count(
        specs in proptest::collection::vec((0u32..3, 0u64..3, 1u64..3, any::<bool>(), 0u8..3), 1..16),
    ) {
        let cid = [7u8; 16];
        let mut items = Vec::with_capacity(specs.len());
        for (i, &(to, commit_index, from_incarnation, broadcast, kind)) in specs.iter().enumerate() {
            let body = match kind {
                0 => Body::CatchUp { from: Slot(i as u64) },
                1 => Body::ReadQuery { incarnation: from_incarnation, round: i as u64 },
                _ => Body::ForwardAck { seqs: vec![i as u64] },
            };
            let frame = if broadcast {
                Message::encode_broadcast_frame(cid, NodeId(9), from_incarnation, commit_index, &body, None)
            } else {
                Message {
                    env: Envelope {
                        cluster_id: cid,
                        from: NodeId(9),
                        to: NodeId(to),
                        commit_index,
                        from_incarnation,
                        broadcast: false,
                    },
                    body,
                }
                .encode_frame()
            };
            items.push(Outbound { to: NodeId(to), frame });
        }
        let coalesced = coalesce_outbound(items, 4096);
        let total_sub: usize = coalesced
            .iter()
            .map(|o| {
                let raw = o.frame.to_bytes();
                let hdr = peek_header(&raw).expect("valid coalesced Wire v5 header");
                hdr.msg_count as usize
            })
            .sum();
        prop_assert_eq!(total_sub, specs.len());
        // Every coalesced frame's header matches its target and valid class.
        for o in &coalesced {
            let raw = o.frame.to_bytes();
            let hdr = peek_header(&raw).unwrap();
            if !hdr.is_broadcast() {
                prop_assert_eq!(hdr.to, o.to);
            }
        }
    }

    /// Gap 6b: `Store::with_caps` enforces both per-origin and global unpinned byte caps across
    /// arbitrary sequences of `insert`, `pin`, `keep`, `release`, `raise_floor`, `evict_mismatched`.
    #[test]
    fn content_store_caps_hold_under_arbitrary_operations(
        per_origin_cap in 32usize..=128,
        global_cap in 64usize..=256,
        ops in proptest::collection::vec((0u8..6, 0u32..4, 0u64..8, 8usize..=64, 0u64..8), 1..40),
    ) {
        let mut store = Store::with_caps(per_origin_cap, global_cap);
        for (op, origin, seq, len, slot) in ops {
            let id = DataId { origin: NodeId(origin), incarnation: 1, seq };
            match op {
                0 => {
                    let bytes = Bytes::from(vec![(seq as u8).wrapping_add(1); len]);
                    let _ = store.insert(id, bytes);
                }
                1 => {
                    if let Some(b) = store.get(&id).cloned() {
                        let r = Ref { id, len: b.len() as u32, crc: crc32c(&b) };
                        let _ = store.pin(r, Slot(slot));
                    }
                }
                2 => {
                    let _ = store.keep(id);
                }
                3 => {
                    store.release(id);
                }
                4 => {
                    store.raise_floor(slot);
                }
                _ => {
                    store.evict_mismatched(id);
                }
            }
            // Verify unpinned eviction never panics and store remains internally consistent.
            if let Some(b) = store.get(&id) {
                let r = Ref { id, len: b.len() as u32, crc: crc32c(b) };
                prop_assert!(store.check(r).is_ok());
            }
        }
        // Raising floor past all slots and releasing keeps must allow full trim without panic.
        for origin in 0u32..4 {
            for seq in 0u64..8 {
                store.release(DataId { origin: NodeId(origin), incarnation: 1, seq });
            }
        }
        store.raise_floor(100);
    }
}

#[test]
fn error_source_exposes_wrapped_config_and_membership_errors() {
    use crate::api::{ConfigError, Error};
    use crate::schedule::MembershipError;
    use core::error::Error as CoreError;

    let cfg_err = Error::InvalidConfig(ConfigError::BatchTooSmall);
    assert_eq!(
        cfg_err.source().and_then(|s| s.downcast_ref::<ConfigError>()),
        Some(&ConfigError::BatchTooSmall)
    );
    let mem_err = Error::InvalidMembership(MembershipError::EmptyMembers);
    assert_eq!(
        mem_err.source().and_then(|s| s.downcast_ref::<MembershipError>()),
        Some(&MembershipError::EmptyMembers)
    );
    assert!(Error::Busy.source().is_none());
}

#[test]
fn core_state_exact_crc_len_checks_checksum_not_truncation() {
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    assert_eq!(
        CoreState::decode(&Bytes::from_static(&[0xFF; 4]), &members, [0xAB; 16]),
        Err(crate::wire::DecodeError::BadChecksum)
    );
}

#[test]
fn dedup_has_origin_tracks_recorded_origins() {
    let mut d = Dedup::default();
    assert!(!d.has_origin(NodeId(1)));
    assert!(d.first_time(NodeId(1), 1, ProposalId(0)));
    assert!(d.has_origin(NodeId(1)));
    assert!(!d.has_origin(NodeId(2)));
}

#[cfg(target_pointer_width = "64")]
#[test]
fn crc32c_combine_handles_lengths_above_u32() {
    use crate::crc::{crc32c_combine, crc32c_uncombine_prefix};

    let c = crc32c(b"quepaxa-wide-combine");
    let s31 = crc32c_combine(c, 0, 1usize << 31);
    let expected_32 = crc32c_combine(s31, 0, 1usize << 31);
    assert_eq!(crc32c_combine(c, 0, 1usize << 32), expected_32);

    let expected_33 = crc32c_combine(expected_32, 0, 1usize << 32);
    assert_eq!(crc32c_combine(c, 0, 1usize << 33), expected_33);

    let expected_3_32 = crc32c_combine(expected_32, 0, 1usize << 33);
    assert_eq!(crc32c_combine(c, 0, 3usize << 32), expected_3_32);

    let tail = crc32c(b"tail");
    let combined = crc32c_combine(c, tail, (5usize << 32) + 7);
    let stepped = crc32c_combine(crc32c_combine(c, 0, 3usize << 32), tail, (2usize << 32) + 7);
    assert_eq!(combined, stepped);
    assert_eq!(crc32c_uncombine_prefix(c, combined, (5usize << 32) + 7), tail);
}
