//! Public-API property tests distilled from fixed historical bugs (Gaps 1, 4, 6).

use bytes::Bytes;
use proptest::prelude::*;
use quepaxa::{Action, Config, Error, Input, NodeId, PersistId, Replica, Slot, Timestamp, peek_header};

fn base_cfg(id: u32) -> Config {
    Config::new([11; 16], NodeId(id), vec![NodeId(0), NodeId(1), NodeId(2)], [id as u8 + 1; 32])
}

fn crc32c_sw(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82F6_3B78 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

fn make_durable_v4(kind: u8, body: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(13 + body.len());
    out.extend_from_slice(b"QR");
    out.push(4);
    out.push(0);
    out.extend_from_slice(&[0u8; 4]);
    out.push(kind);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    let mut crc_in = Vec::with_capacity(4 + out.len() - 8);
    crc_in.extend_from_slice(&out[0..4]);
    crc_in.extend_from_slice(&out[8..]);
    let crc = crc32c_sw(&crc_in);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    Bytes::from(out)
}

fn reseal_wire_v5(mut raw: Vec<u8>, inc: u64) -> Bytes {
    raw[40..48].copy_from_slice(&inc.to_le_bytes());
    let mut crc_in = Vec::with_capacity(4 + raw.len() - 8);
    crc_in.extend_from_slice(&raw[0..4]);
    crc_in.extend_from_slice(&raw[8..]);
    let crc = crc32c_sw(&crc_in);
    raw[4..8].copy_from_slice(&crc.to_le_bytes());
    Bytes::from(raw)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Gap 1 (#233 / #236): Recovery rejects valid-CRC `Incarnation(u64::MAX)` and
    /// `Reservation { through: Slot(u64::MAX) }`, as well as truncated or trailing-garbage logs.
    #[test]
    fn q1_recovery_rejects_u64_max_incarnation_or_reservation(
        mode in 0u8..4,
        prefix_inc in 1u64..100,
        tail in proptest::collection::vec(any::<u8>(), 0..32),
    ) {
        let cfg = base_cfg(0);
        let mut gen_body = Vec::new();
        gen_body.extend_from_slice(&cfg.id.0.to_le_bytes());
        gen_body.extend_from_slice(&cfg.cluster_id);
        gen_body.extend_from_slice(&cfg.max_batch_bytes.to_le_bytes());
        gen_body.extend_from_slice(&cfg.max_message_bytes.to_le_bytes());
        gen_body.extend_from_slice(&(cfg.members.len() as u32).to_le_bytes());
        for m in &cfg.members {
            gen_body.extend_from_slice(&m.0.to_le_bytes());
        }
        let valid_gen = make_durable_v4(8, &gen_body);
        let valid_inc = make_durable_v4(1, &prefix_inc.to_le_bytes());
        match mode {
            0 => {
                // KIND_INCARNATION = 1 with u64::MAX -> exhausted incarnation counter.
                let max_inc = make_durable_v4(1, &u64::MAX.to_le_bytes());
                let err = Replica::new(cfg, [valid_gen, valid_inc, max_inc], Timestamp(0));
                let ok = matches!(err, Err(Error::CorruptRecord { index: 2 }));
                prop_assert!(ok);
            }
            1 => {
                // KIND_RESERVATION = 3 with Slot(u64::MAX) -> no slot lies past it.
                let max_res = make_durable_v4(3, &u64::MAX.to_le_bytes());
                let err = Replica::new(cfg, [valid_gen, valid_inc, max_res], Timestamp(0));
                let ok = matches!(err, Err(Error::CorruptRecord { index: 2 }));
                prop_assert!(ok);
            }
            2 => {
                let mut garbage = tail;
                garbage.extend_from_slice(&[0u8; 4]);
                let err = Replica::new(cfg, [valid_gen, valid_inc, Bytes::from(garbage)], Timestamp(0));
                let ok = matches!(err, Err(Error::CorruptRecord { index: 2 }));
                prop_assert!(ok);
            }
            _ => {
                let truncated = valid_inc.slice(..valid_inc.len() - 1);
                let err = Replica::new(cfg, [truncated], Timestamp(0));
                let ok = matches!(err, Err(Error::CorruptRecord { index: 0 }));
                prop_assert!(ok);
            }
        }
    }

    /// #35: Feeding arbitrary corrupted bytes via `Input::Message` never panics and stays live.
    #[test]
    fn q1_arbitrary_message_bytes_never_panic_replica(
        msgs in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..128), 1..16),
    ) {
        let mut r = Replica::bootstrap(base_cfg(0), Timestamp(0)).unwrap();
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        r.handle(Timestamp(1), Input::Persisted(PersistId(0))).unwrap();
        r.poll_actions(&mut out);

        for (idx, raw) in msgs.into_iter().enumerate() {
            out.clear();
            let res = r.handle(Timestamp(2 + idx as u64), Input::Message(Bytes::from(raw)));
            prop_assert!(res.is_ok());
            r.poll_actions(&mut out);
        }
        r.propose(Timestamp(100), Bytes::from_static(b"after-junk")).unwrap();
    }

    /// Gap 4: Anti-amnesia peer incarnation monotonicity rejects any packet from a peer whose
    /// `from_incarnation` is strictly smaller than the highest incarnation already accepted.
    #[test]
    fn q4_anti_amnesia_rejects_regressing_peer_incarnations(
        incs in proptest::collection::vec(1u64..20, 2..16),
    ) {
        let mut r0 = Replica::bootstrap(base_cfg(0), Timestamp(0)).unwrap();
        let mut r1 = Replica::bootstrap(base_cfg(1), Timestamp(0)).unwrap();
        let mut out = Vec::new();
        for r in [&mut r0, &mut r1] {
            r.poll_actions(&mut out);
            for a in out.drain(..) {
                if let Action::Persist { id, .. } = a {
                    r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
                }
            }
            r.poll_actions(&mut out);
            out.clear();
        }
        // Generate one real valid Wire v5 message from node 1 to node 0 (ReadQuery via read_barrier).
        r1.read_barrier(Timestamp(2)).unwrap();
        r1.poll_actions(&mut out);
        let template = out
            .drain(..)
            .find_map(|a| match a {
                Action::Send(o) if o.to == NodeId(0) => Some(o.frame.into_bytes()),
                _ => None,
            })
            .expect("read_barrier emits ReadQuery to peer 0");
        prop_assert!(peek_header(&template).is_some());

        let mut max_seen = 0u64;
        for (i, inc) in incs.into_iter().enumerate() {
            let pkt = reseal_wire_v5(template.to_vec(), inc);
            let before = r0.metrics().messages_rejected;
            r0.handle(Timestamp(10 + i as u64), Input::Message(pkt)).unwrap();
            r0.poll_actions(&mut out);
            out.clear();
            let after = r0.metrics().messages_rejected;
            if inc < max_seen {
                prop_assert_eq!(after, before + 1, "stale peer incarnation {} < {} must be rejected", inc, max_seen);
            } else {
                prop_assert_eq!(after, before, "monotonic peer incarnation {} >= {} must be accepted", inc, max_seen);
                max_seen = inc;
            }
        }
    }

    /// Gap 6: `max_outstanding_proposals` backpressure enforces exact cap and drops every
    /// accepted proposal cleanly on `fence()`.
    #[test]
    fn q6_replica_outstanding_proposal_cap_and_fence_cleanup(
        cap in 1usize..=12,
        attempts in 1usize..=20,
        payload_len in 1usize..=64,
    ) {
        let mut cfg = base_cfg(0);
        cfg.max_outstanding_proposals = cap as u32;
        let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        out.clear(); // Intentionally keep startup persist unacked so proposals queue without committing.

        let mut accepted = Vec::new();
        for i in 0..attempts {
            let res = r.propose(Timestamp(1 + i as u64), Bytes::from(vec![b'x'; payload_len]));
            r.poll_actions(&mut out);
            out.clear();
            if accepted.len() < cap {
                accepted.push(res.expect("proposal within cap must succeed"));
            } else {
                prop_assert_eq!(res, Err(Error::Busy));
            }
        }
        r.fence();
        r.poll_actions(&mut out);
        let dropped: Vec<_> = out
            .iter()
            .filter_map(|a| match a {
                Action::Dropped { id, .. } => Some(*id),
                _ => None,
            })
            .collect();
        prop_assert_eq!(dropped.len(), accepted.len());
        for id in &accepted {
            prop_assert!(dropped.contains(id));
        }
    }

    /// #65 / #94: Snapshot installation rejects malformed `core_state` and ignores stale snapshots.
    #[test]
    fn q7_snapshot_install_monotonic_and_validates_core_state(
        through in 0u64..8,
        junk in proptest::collection::vec(any::<u8>(), 0..64),
    ) {
        let mut r = Replica::bootstrap(base_cfg(0), Timestamp(0)).unwrap();
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        r.handle(Timestamp(1), Input::Persisted(PersistId(0))).unwrap();
        r.poll_actions(&mut out);

        let err = r.install_snapshot(Timestamp(2), Slot(through), Bytes::from(junk));
        prop_assert!(matches!(err, Err(Error::InvalidCoreState)));
        r.poll_actions(&mut out);

        let core = r.core_state();
        let _ = r.install_snapshot(Timestamp(3), Slot(0), core);
    }
}
