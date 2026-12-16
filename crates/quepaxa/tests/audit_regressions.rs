//! Regression tests for 1.0 audit readiness (M1).

mod common;

use std::collections::VecDeque;

use bytes::Bytes;
use common::{T0, config, drain, msg, settle};
use quepaxa::{Action, Config, Error, Input, NodeId, OutboundClass, Replica, Slot, Timestamp, peek_header};

const SUB_KIND_RECORD_REQUEST: u8 = 1;
const SUB_KIND_DECIDED: u8 = 3;
const SUB_KIND_CATCH_UP: u8 = 4;
const SUB_KIND_READ_QUERY: u8 = 8;
const SUB_KIND_DATA: u8 = 13;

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
    out.push(5); // WIRE_VERSION
    out.push(0); // flags
    out.extend_from_slice(&[0u8; 4]); // crc placeholder
    out.extend_from_slice(&cluster_id);
    out.extend_from_slice(&from.to_le_bytes());
    out.extend_from_slice(&to.to_le_bytes());
    out.extend_from_slice(&0u64.to_le_bytes()); // commit_index
    out.extend_from_slice(&inc.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes()); // msg_count
    out.push(kind);
    out.push(0); // sub_flags
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    let mut covered = Vec::with_capacity(out.len() - 4);
    covered.extend_from_slice(&out[0..4]);
    covered.extend_from_slice(&out[8..]);
    out[4..8].copy_from_slice(&crc32c_sw(&covered).to_le_bytes());
    Bytes::from(out)
}

fn durable_record(version: u8, flags: u8, kind: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(13 + body.len());
    out.extend_from_slice(b"QR");
    out.push(version);
    out.push(flags);
    out.extend_from_slice(&[0u8; 4]);
    out.push(kind);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    let mut cov = Vec::with_capacity(out.len() - 4);
    cov.extend_from_slice(&out[0..4]);
    cov.extend_from_slice(&out[8..]);
    out[4..8].copy_from_slice(&crc32c_sw(&cov).to_le_bytes());
    out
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

#[cfg(not(quepaxa_model))]
#[test]
fn replica_does_not_impl_clone_or_hash_without_model_cfg() {
    struct Wrap<T>(core::marker::PhantomData<T>);
    impl<T: Clone> Wrap<T> {
        #[allow(dead_code, reason = "compile-time negative Clone probe")]
        fn has_clone(&self) -> bool {
            true
        }
    }
    trait NoClone {
        fn has_clone(&self) -> bool {
            false
        }
    }
    impl<T> NoClone for Wrap<T> {}
    struct HashWrap<T>(core::marker::PhantomData<T>);
    impl<T: core::hash::Hash> HashWrap<T> {
        #[allow(dead_code, reason = "compile-time negative Hash probe")]
        fn has_hash(&self) -> bool {
            true
        }
    }
    trait NoHash {
        fn has_hash(&self) -> bool {
            false
        }
    }
    impl<T> NoHash for HashWrap<T> {}
    assert!(!Wrap::<Replica>(core::marker::PhantomData).has_clone());
    assert!(!HashWrap::<Replica>(core::marker::PhantomData).has_hash());
}

#[test]
fn bootstrap_vs_new_rejects_empty_durable_state() {
    let cfg = config(&[0, 1, 2]);
    assert_eq!(
        Replica::new(cfg.clone(), [], T0).err(),
        Some(Error::InvalidConfig(quepaxa::ConfigError::EmptyDurable))
    );
    let mut r = Replica::bootstrap(cfg.clone(), T0).unwrap();
    let mut disk = Vec::new();
    settle(&mut r, &mut disk);
    assert!(!disk.is_empty());
    let mut r2 = Replica::new(cfg, disk, T0).unwrap();
    assert_eq!(r2.incarnation(), 2);
    assert!(!drain(&mut r2).is_empty());
}

#[test]
fn wire_cluster_id_isolates_members_batch_bytes_and_leader_order_preserving_prefix() {
    let mut base = config(&[0, 1, 2]);
    let r_base = Replica::bootstrap(base.clone(), T0).unwrap();
    let base_wire = r_base.wire_cluster_id();
    assert_eq!(&base_wire[..8], &base.cluster_id[..8]);

    let mut reordered_members = base.clone();
    reordered_members.members.reverse();
    assert_eq!(Replica::bootstrap(reordered_members, T0).unwrap().wire_cluster_id(), base_wire);

    let mut diff_batch = base.clone();
    diff_batch.max_batch_bytes *= 2;
    let diff_batch_wire = Replica::bootstrap(diff_batch, T0).unwrap().wire_cluster_id();
    assert_eq!(&diff_batch_wire[..8], &base.cluster_id[..8]);
    assert_ne!(diff_batch_wire, base_wire);

    base.leader_order = vec![NodeId(2), NodeId(0), NodeId(1)];
    let diff_order_wire = Replica::bootstrap(base, T0).unwrap().wire_cluster_id();
    assert_eq!(&diff_order_wire[..8], &diff_batch_wire[..8]);
    assert_ne!(diff_order_wire, base_wire);
}

#[test]
fn peer_incarnation_rejects_regressions_only_post_crc_and_prunes_retired_peers() {
    let mut cfg0 = config(&[0, 1, 2]);
    cfg0.id = NodeId(0);
    let mut r = Replica::bootstrap(cfg0, T0).unwrap();
    settle(&mut r, &mut Vec::new());
    let wid = r.wire_cluster_id();

    let rq = [1u64.to_le_bytes(), 1u64.to_le_bytes()].concat();

    // Bad CRC packet with inc=999 must NOT poison peer_incarnations[1].
    let mut bad_crc = wire_v5_pkt(wid, 1, 0, 999, SUB_KIND_READ_QUERY, &rq).to_vec();
    let last = bad_crc.len() - 1;
    bad_crc[last] ^= 0xFF;
    r.handle(T0, Input::Message(Bytes::from(bad_crc))).unwrap();
    assert_eq!(r.metrics().messages_rejected, 1);

    // Unknown sender (99) with inc=999 must NOT affect known sender 1, and non-request rejected.
    let unknown_reply = wire_v5_pkt(wid, 99, 0, 999, SUB_KIND_DECIDED, &[]);
    r.handle(T0, Input::Message(unknown_reply)).unwrap();
    assert_eq!(r.metrics().messages_rejected, 2);

    // Valid packet from peer 1 at inc=5 is accepted cleanly (not poisoned by bad CRC packet).
    let ok5 = wire_v5_pkt(wid, 1, 0, 5, SUB_KIND_READ_QUERY, &rq);
    r.handle(T0, Input::Message(ok5)).unwrap();
    assert_eq!(r.metrics().messages_rejected, 2);
    drain(&mut r);

    // Regression from peer 1 at inc=4 is rejected.
    let stale4 = wire_v5_pkt(wid, 1, 0, 4, SUB_KIND_READ_QUERY, &rq);
    r.handle(T0, Input::Message(stale4)).unwrap();
    assert_eq!(r.metrics().messages_rejected, 3);

    // Removing peer 2 without any Dedup entry from peer 2, advancing > 64 slots, and compacting
    // prunes peer 2's incarnation state so peer 2 can rejoin on fresh genesis (incarnation=1).
    let mut rs: Vec<Replica> = (0..3)
        .map(|i| {
            let mut c = config(&[0, 1, 2]);
            c.id = NodeId(i);
            Replica::bootstrap(c, T0).unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); 3];
    run_cluster(&mut rs, &mut disks);

    // Peer 2 talks at inc=5 first.
    let p2_msg = wire_v5_pkt(rs[0].wire_cluster_id(), 2, 0, 5, SUB_KIND_CATCH_UP, &0u64.to_le_bytes());
    rs[0].handle(T0, Input::Message(p2_msg)).unwrap();
    run_cluster(&mut rs, &mut disks);

    // Reconfigure to [0, 1] only, advance past LAG=64, then apply a second order change on [0, 1]
    // so Schedule prunes epoch 0 (which knew peer 2), and compact.
    rs[0].propose_reconfiguration(T0, vec![NodeId(0), NodeId(1)], vec![]).unwrap();
    run_cluster(&mut rs, &mut disks);
    for _ in 0..70 {
        rs[0].propose(T0, Bytes::from_static(b"fill")).unwrap();
        run_cluster(&mut rs, &mut disks);
    }
    rs[0].propose_reconfiguration(T0, vec![NodeId(0), NodeId(1)], vec![]).unwrap();
    run_cluster(&mut rs, &mut disks);
    let cs = rs[0].core_state();
    let through = Slot(rs[0].emitted_index() - 1);
    rs[0].compact(T0, through, cs).unwrap();
    run_cluster(&mut rs, &mut disks);

    // Peer 2's old incarnation was pruned because it never entered Dedup and left Schedule.
    let p2_fresh = wire_v5_pkt(rs[0].wire_cluster_id(), 2, 0, 1, SUB_KIND_CATCH_UP, &0u64.to_le_bytes());
    let rej_before = rs[0].metrics().messages_rejected;
    rs[0].handle(T0, Input::Message(p2_fresh)).unwrap();
    assert_eq!(rs[0].metrics().messages_rejected, rej_before);
}

#[test]
fn max_outstanding_bytes_caps_proposals_and_validates_lower_bound() {
    let mut bad = config(&[0]);
    bad.max_outstanding_bytes = Some(bad.max_batch_bytes - 1);
    assert!(matches!(Replica::bootstrap(bad, T0), Err(Error::InvalidConfig(_))));

    let mut cfg = config(&[0]);
    cfg.max_batch_bytes = 128;
    cfg.max_outstanding_bytes = Some(160);
    let mut r = Replica::bootstrap(cfg, T0).unwrap();
    settle(&mut r, &mut Vec::new());

    // First proposal (~29 + 70 = 99 B <= 160 B) fits; second pushes past 160 B -> Error::Busy.
    let mut rs = [r];
    let mut disks = vec![Vec::new()];
    rs[0].propose(T0, Bytes::from(vec![b'a'; 70])).unwrap();
    let p = drain(&mut rs[0]);
    assert_eq!(rs[0].propose(T0, Bytes::from(vec![b'b'; 70])), Err(Error::Busy));
    for a in p {
        if let Action::Persist { id, .. } = a {
            rs[0].handle(T0, Input::Persisted(id)).unwrap();
        }
    }
    run_cluster(&mut rs, &mut disks);
    // Once committed, budget frees up for new proposals.
    rs[0].propose(T0, Bytes::from(vec![b'c'; 70])).unwrap();
}

#[test]
fn unknown_data_origin_is_rejected_and_far_out_of_window_request_does_not_park() {
    let mut r = Replica::bootstrap(config(&[0, 1, 2]), T0).unwrap();
    settle(&mut r, &mut Vec::new());
    let wid = r.wire_cluster_id();

    // DataId with non-member origin 99 must be rejected before entering Store.
    let mut data_body = Vec::new();
    data_body.extend_from_slice(&99u32.to_le_bytes()); // DataId.origin
    data_body.extend_from_slice(&1u64.to_le_bytes()); // DataId.incarnation
    data_body.extend_from_slice(&0u64.to_le_bytes()); // DataId.seq
    data_body.extend_from_slice(&4u32.to_le_bytes());
    data_body.extend_from_slice(b"evil");
    let pkt = wire_v5_pkt(wid, 1, 0, 1, SUB_KIND_DATA, &data_body);
    r.handle(T0, Input::Message(pkt)).unwrap();
    assert_eq!(r.metrics().messages_rejected, 1);

    // Out-of-window RecordRequest way beyond committed + 4 * window must neither park nor reply.
    let mut req_body = Vec::new();
    req_body.extend_from_slice(&1_000_000u64.to_le_bytes());
    req_body.extend_from_slice(&4u32.to_le_bytes());
    let far_pkt = wire_v5_pkt(wid, 1, 0, 1, SUB_KIND_RECORD_REQUEST, &req_body);
    r.handle(T0, Input::Message(far_pkt)).unwrap();
    assert_eq!(r.metrics().parked_requests, 0);
}

#[test]
fn core_state_v7_cluster_id_extensions_and_rejections() {
    let seal_core = |mut raw: Vec<u8>| {
        let crc = crc32c_sw(&raw);
        raw.extend_from_slice(&crc.to_le_bytes());
        raw
    };
    let mut r_src = Replica::bootstrap(config(&[0]), T0).unwrap();
    let mut disk = Vec::new();
    settle(&mut r_src, &mut disk);
    r_src.propose(T0, Bytes::from_static(b"snap-entry")).unwrap();
    settle(&mut r_src, &mut disk);
    let cs = r_src.core_state();
    assert_eq!(cs[0], 7);
    assert_eq!(&cs[2..18], &[9; 16]);
    assert_eq!(&cs[2..10], &r_src.wire_cluster_id()[..8]);

    let mut bad_crc = cs.to_vec();
    bad_crc[4] ^= 0x01;
    let mut r_dst = Replica::bootstrap(config(&[0]), T0).unwrap();
    settle(&mut r_dst, &mut Vec::new());
    assert_eq!(r_dst.install_snapshot(T0, Slot(0), Bytes::from(bad_crc)), Err(Error::InvalidCoreState));

    let mut wrong_cluster = cs[..cs.len() - 4].to_vec();
    wrong_cluster[2] ^= 0xFF;
    let wrong_cluster = seal_core(wrong_cluster);
    assert_eq!(
        r_dst.install_snapshot(T0, Slot(0), Bytes::from(wrong_cluster.clone())),
        Err(Error::InvalidCoreState)
    );

    let mut comp_body = 0u64.to_le_bytes().to_vec();
    comp_body.extend_from_slice(&(wrong_cluster.len() as u32).to_le_bytes());
    comp_body.extend_from_slice(&wrong_cluster);
    let bad_comp = Bytes::from(durable_record(4, 0, 5, &comp_body));
    assert_eq!(Replica::new(config(&[0]), [bad_comp], T0).err(), Some(Error::CorruptRecord { index: 0 }));

    let mut v6 = cs[..cs.len() - 4].to_vec();
    v6[0] = 6;
    assert_eq!(r_dst.install_snapshot(T0, Slot(0), Bytes::from(seal_core(v6))), Err(Error::InvalidCoreState));

    let mut crit = cs[..cs.len() - 4].to_vec();
    crit[1] = 0xF0;
    assert_eq!(
        r_dst.install_snapshot(T0, Slot(0), Bytes::from(seal_core(crit))),
        Err(Error::InvalidCoreState)
    );

    let mut bad_ext = cs[..cs.len() - 4].to_vec();
    bad_ext[1] = 1;
    bad_ext.extend_from_slice(&50u16.to_le_bytes());
    bad_ext.extend_from_slice(b"short");
    assert_eq!(
        r_dst.install_snapshot(T0, Slot(0), Bytes::from(seal_core(bad_ext))),
        Err(Error::InvalidCoreState)
    );

    let mut with_ext = cs[..cs.len() - 4].to_vec();
    with_ext[1] = 1;
    with_ext.extend_from_slice(&4u16.to_le_bytes());
    with_ext.extend_from_slice(b"cext");
    assert_eq!(r_dst.install_snapshot(T0, Slot(0), Bytes::from(seal_core(with_ext))), Ok(true));
}

#[test]
fn content_mismatch_eviction_and_refetch_commits_valid_batch() {
    let mut rs: Vec<Replica> = (0..3)
        .map(|i| {
            let mut c = config(&[0, 1, 2]);
            c.id = NodeId(i);
            c.inline_batch_bytes = 64;
            c.max_batch_bytes = 4096;
            c.max_message_bytes = 16 * 1024;
            Replica::bootstrap(c, T0).unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); 3];
    run_cluster(&mut rs, &mut disks);

    let mut bad_data = Vec::new();
    bad_data.extend_from_slice(&1u32.to_le_bytes()); // DataId.origin = 1
    bad_data.extend_from_slice(&1u64.to_le_bytes()); // DataId.incarnation = 1
    bad_data.extend_from_slice(&0u64.to_le_bytes()); // DataId.seq = 0
    bad_data.extend_from_slice(&4u32.to_le_bytes());
    bad_data.extend_from_slice(b"junk");
    let pkt = wire_v5_pkt(rs[2].wire_cluster_id(), 1, 2, 1, SUB_KIND_DATA, &bad_data);
    rs[2].handle(T0, Input::Message(pkt)).unwrap();
    let _ = drain(&mut rs[2]);

    let payload = Bytes::from(vec![b'v'; 200]);
    rs[1].propose(T0, payload).unwrap();
    let mut q = VecDeque::new();
    let mut to_n2 = Vec::new();
    let mut enqueue_01 = |idx: usize, a: Action, q: &mut VecDeque<(usize, Input)>| match a {
        Action::Persist { id, records, then, mode } => {
            if mode.is_replace() {
                disks[idx].clear();
            }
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
    };
    for (i, r) in rs.iter_mut().enumerate().take(2) {
        for a in drain(r) {
            enqueue_01(i, a, &mut q);
        }
    }
    while let Some((idx, inp)) = q.pop_front() {
        rs[idx].handle(T0, inp).unwrap();
        for a in drain(&mut rs[idx]) {
            enqueue_01(idx, a, &mut q);
        }
    }
    assert_eq!(rs[0].emitted_index(), 1);
    assert_eq!(rs[2].emitted_index(), 0);

    for o in to_n2 {
        let raw = o.frame.to_bytes();
        let hdr = peek_header(&raw).unwrap();
        if hdr.class() != OutboundClass::Bulk {
            rs[2].handle(T0, Input::Message(raw)).unwrap();
            let _ = drain(&mut rs[2]);
        }
    }
    run_cluster(&mut rs, &mut disks);
    let mut step = 0;
    while rs[2].emitted_index() < 1 && step < 6 {
        if let Some(due) = rs[2].next_deadline() {
            rs[2].handle_timeout(due).unwrap();
            run_cluster(&mut rs, &mut disks);
        }
        step += 1;
    }
    assert!(rs[2].metrics().fetches >= 1, "mismatched batch must trigger Fetch");
    assert_eq!(rs[2].emitted_index(), 1);
    assert_eq!(rs[2].metrics().corrupt_batches, 0);
    assert_ne!(rs[2].propose(Timestamp(2_000_000_000), Bytes::from_static(b"live")), Err(Error::Fenced));
}

#[test]
fn replica_debug_is_concise_and_redacts_seed() {
    let cfg = Config::new([3; 16], NodeId(0), vec![NodeId(0)], [0xAB; 32]);
    let r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let formatted = format!("{r:?}");
    assert!(formatted.contains("Replica"), "{formatted}");
    assert!(formatted.contains("id: NodeId(0)"), "{formatted}");
    assert!(formatted.contains("incarnation: 1"), "{formatted}");
    assert!(formatted.contains("committed: 0"), "{formatted}");
    assert!(!formatted.contains("171, 171, 171"), "{formatted}");
}
