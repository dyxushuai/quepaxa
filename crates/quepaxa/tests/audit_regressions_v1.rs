//! 1.0 audit regression tests for core `Replica` (split from `audit_regressions_extra.rs`).

mod common;

use std::collections::VecDeque;

use bytes::Bytes;
use common::{T0, config, drain, msg, settle};
use quepaxa::{Action, Config, Error, Input, NodeId, Replica, Slot, peek_header};

const SUB_KIND_RECORD_REQUEST: u8 = 1;
const SUB_KIND_ENTRIES: u8 = 5;
const SUB_KIND_DATA: u8 = 13;
const SUB_KIND_FETCH: u8 = 14;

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

fn wire_v5_many_pkt(cluster_id: [u8; 16], from: u32, to: u32, inc: u64, subs: &[(u8, &[u8])]) -> Bytes {
    let mut out = Vec::new();
    out.extend_from_slice(b"QP");
    out.push(5);
    out.push(0);
    out.extend_from_slice(&[0u8; 4]);
    out.extend_from_slice(&cluster_id);
    out.extend_from_slice(&from.to_le_bytes());
    out.extend_from_slice(&to.to_le_bytes());
    out.extend_from_slice(&0u64.to_le_bytes());
    out.extend_from_slice(&inc.to_le_bytes());
    out.extend_from_slice(&(subs.len() as u16).to_le_bytes());
    for &(kind, body) in subs {
        out.push(kind);
        out.push(0);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(body);
    }
    let mut covered = Vec::with_capacity(out.len() - 4);
    covered.extend_from_slice(&out[0..4]);
    covered.extend_from_slice(&out[8..]);
    out[4..8].copy_from_slice(&crc32c_sw(&covered).to_le_bytes());
    Bytes::from(out)
}

fn wire_v5_pkt(cluster_id: [u8; 16], from: u32, to: u32, inc: u64, kind: u8, body: &[u8]) -> Bytes {
    wire_v5_many_pkt(cluster_id, from, to, inc, &[(kind, body)])
}

fn encode_app_batch(origin: u32, inc: u64, seq: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(29 + payload.len());
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&origin.to_le_bytes());
    out.extend_from_slice(&inc.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.push(0);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

fn record_request_body(slot: u64, from: u32, seq: u64, payload: &[u8]) -> Vec<u8> {
    let val = encode_app_batch(from, 1, seq, payload);
    let mut body = Vec::new();
    body.extend_from_slice(&slot.to_le_bytes());
    body.extend_from_slice(&4u32.to_le_bytes());
    body.extend_from_slice(&9u64.to_le_bytes());
    body.extend_from_slice(&from.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&seq.to_le_bytes());
    body.extend_from_slice(&(val.len() as u32).to_le_bytes());
    body.extend_from_slice(&val);
    body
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
fn is_fenced_reflects_storage_failure_and_blocks_snapshots() {
    let mut r = Replica::bootstrap(config(&[0]), T0).unwrap();
    let mut disk = Vec::new();
    assert!(!r.is_fenced());
    settle(&mut r, &mut disk);
    r.propose(T0, Bytes::from_static(b"s0")).unwrap();
    settle(&mut r, &mut disk);
    let cs0 = r.core_state();

    r.handle(T0, Input::StorageFailed).unwrap();
    let _ = drain(&mut r);
    assert!(r.is_fenced());
    assert!(!r.is_idle());
    assert_eq!(r.next_deadline(), None);
    assert_eq!(r.can_install_snapshot(Slot(0), &cs0), Err(Error::Fenced));

    let mut r2 = Replica::bootstrap(config(&[0]), T0).unwrap();
    settle(&mut r2, &mut Vec::new());
    let pid2 = r2.propose(T0, Bytes::from_static(b"y")).unwrap();
    drain(&mut r2);
    r2.fence();
    assert!(matches!(drain(&mut r2).as_slice(), [Action::Dropped { id, .. }] if *id == pid2));
    assert!(r2.is_fenced() && !r2.is_idle() && r2.next_deadline().is_none());
    assert_eq!(r2.propose(T0, Bytes::new()), Err(Error::Fenced));
}

#[test]
fn can_install_snapshot_validates_read_only_without_mutating_or_requiring_drain() {
    let mut rs: Vec<Replica> = (0..3)
        .map(|i| {
            let mut c = config(&[0, 1, 2]);
            c.id = NodeId(i);
            Replica::bootstrap(c, T0).unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); 3];
    run_cluster(&mut rs, &mut disks);

    rs[0].propose(T0, Bytes::from_static(b"s0")).unwrap();
    run_cluster(&mut rs, &mut disks);
    let cs0 = rs[0].core_state();

    rs[0].propose(T0, Bytes::from_static(b"s1")).unwrap();
    run_cluster(&mut rs, &mut disks);
    let cs1 = rs[0].core_state();

    let mut fresh = Replica::bootstrap(config(&[0, 1, 2]), T0).unwrap();
    assert_eq!(fresh.can_install_snapshot(Slot(0), &cs0), Ok(true));
    assert_eq!(fresh.emitted_index(), 0);
    assert_eq!(fresh.can_install_snapshot(Slot(1), &cs0), Err(Error::InvalidCoreState));
    assert_eq!(fresh.can_install_snapshot(Slot(0), b"corrupt"), Err(Error::InvalidCoreState));

    let mut wrong_order_cfg = config(&[0, 1, 2]);
    wrong_order_cfg.leader_order = vec![NodeId(1), NodeId(0), NodeId(2)];
    let wrong_order = Replica::bootstrap(wrong_order_cfg, T0).unwrap();
    assert_eq!(wrong_order.can_install_snapshot(Slot(0), &cs0), Err(Error::InvalidCoreState));

    let wrong_cluster_cfg = Config::new([7; 16], NodeId(0), vec![NodeId(0), NodeId(1), NodeId(2)], [1; 32]);
    let wrong_cluster = Replica::bootstrap(wrong_cluster_cfg, T0).unwrap();
    assert_eq!(wrong_cluster.can_install_snapshot(Slot(0), &cs0), Err(Error::InvalidCoreState));

    let mut fresh_disk = Vec::new();
    settle(&mut fresh, &mut fresh_disk);
    assert_eq!(fresh.install_snapshot(T0, Slot(0), cs0.clone()), Ok(true));
    settle(&mut fresh, &mut fresh_disk);
    assert_eq!(fresh.can_install_snapshot(Slot(0), &cs0), Ok(false));
    assert_eq!(fresh.can_install_snapshot(Slot(1), &cs1), Ok(true));
}

#[test]
fn outbound_frames_with_differing_commit_index_do_not_coalesce() {
    let mut rs: Vec<Replica> = (0..3)
        .map(|i| {
            let mut c = config(&[0, 1, 2]);
            c.id = NodeId(i);
            Replica::bootstrap(c, T0).unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); 3];
    run_cluster(&mut rs, &mut disks);

    rs[0].propose(T0, Bytes::from_static(b"s0")).unwrap();
    run_cluster(&mut rs, &mut disks);
    assert_eq!(rs[2].commit_index(), 1);

    let wid = rs[2].wire_cluster_id();
    let req0 = record_request_body(0, 1, 10, b"r0");
    let req1 = record_request_body(1, 1, 11, b"r1");
    let val1 = encode_app_batch(1, 1, 12, b"s1");
    let mut entries1 = Vec::new();
    entries1.extend_from_slice(&1u64.to_le_bytes());
    entries1.extend_from_slice(&1u32.to_le_bytes());
    entries1.extend_from_slice(&u64::MAX.to_le_bytes());
    entries1.extend_from_slice(&0u32.to_le_bytes());
    entries1.extend_from_slice(&1u64.to_le_bytes());
    entries1.extend_from_slice(&1u64.to_le_bytes());
    entries1.extend_from_slice(&(val1.len() as u32).to_le_bytes());
    entries1.extend_from_slice(&val1);
    entries1.extend_from_slice(&0u32.to_le_bytes());

    let pkt = wire_v5_many_pkt(
        wid,
        1,
        2,
        1,
        &[(SUB_KIND_RECORD_REQUEST, &req0), (SUB_KIND_ENTRIES, &entries1), (SUB_KIND_RECORD_REQUEST, &req1)],
    );
    rs[2].handle(T0, Input::Message(pkt)).unwrap();
    let sends: Vec<_> = drain(&mut rs[2])
        .into_iter()
        .filter_map(|a| match a {
            Action::Send(o) if o.to == NodeId(1) => Some(peek_header(&o.frame.to_bytes()).unwrap()),
            _ => None,
        })
        .collect();
    assert_eq!(sends.len(), 2, "differing commit_index frames must not coalesce: {sends:?}");
    assert_eq!((sends[0].msg_count, sends[0].commit_index), (1, 1));
    assert_eq!((sends[1].msg_count, sends[1].commit_index), (1, 2));

    let same_pkt =
        wire_v5_many_pkt(wid, 1, 2, 1, &[(SUB_KIND_RECORD_REQUEST, &req0), (SUB_KIND_RECORD_REQUEST, &req1)]);
    rs[2].handle(T0, Input::Message(same_pkt)).unwrap();
    let coalesced: Vec<_> = drain(&mut rs[2])
        .into_iter()
        .filter_map(|a| match a {
            Action::Send(o) if o.to == NodeId(1) => Some(peek_header(&o.frame.to_bytes()).unwrap()),
            _ => None,
        })
        .collect();
    assert_eq!(coalesced.len(), 1);
    assert_eq!((coalesced[0].msg_count, coalesced[0].commit_index), (2, 2));
}

#[test]
fn observer_record_request_with_large_window_preserves_was_member() {
    let mut cfg = config(&[0, 1, 2]);
    cfg.id = NodeId(9);
    cfg.max_in_flight_slots = 17;
    let mut obs = Replica::bootstrap(cfg.clone(), T0).unwrap();
    let mut disk = Vec::new();
    settle(&mut obs, &mut disk);

    let body = record_request_body(0, 1, 0, b"obs-reg");
    let pkt = wire_v5_pkt(obs.wire_cluster_id(), 1, 9, 1, SUB_KIND_RECORD_REQUEST, &body);
    obs.handle(T0, Input::Message(pkt)).unwrap();
    settle(&mut obs, &mut disk);
    #[cfg(quepaxa_model)]
    obs.check_entries().unwrap();

    let mut obs2 = Replica::new(cfg, disk, T0).unwrap();
    let _ = drain(&mut obs2);
    assert_eq!(obs2.commit_index(), 0);
    #[cfg(quepaxa_model)]
    obs2.check_entries().unwrap();
}

fn encode_reconfig_batch(origin: u32, inc: u64, seq: u64, generation: u64, members: &[u32]) -> Vec<u8> {
    let mut change = Vec::with_capacity(12 + 4 * members.len());
    change.extend_from_slice(&generation.to_le_bytes());
    change.extend_from_slice(&(members.len() as u32).to_le_bytes());
    for &m in members {
        change.extend_from_slice(&m.to_le_bytes());
    }
    let mut out = Vec::with_capacity(29 + change.len());
    out.extend_from_slice(&(1u32 | (1u32 << 29)).to_le_bytes()); // HAS_CHANGES_FLAG | 1
    out.extend_from_slice(&origin.to_le_bytes());
    out.extend_from_slice(&inc.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.push(2); // ENTRY_RECONFIGURE
    out.extend_from_slice(&(change.len() as u32).to_le_bytes());
    out.extend_from_slice(&change);
    out
}

#[test]
fn on_entries_releases_kept_when_midpage_reconfig_rejects_data() {
    // Node 0 starts outside initial members [1, 2], so unknown origin 9 is initially accepted.
    let mut cfg = config(&[1, 2]);
    cfg.id = NodeId(0);
    let mut r = Replica::bootstrap(cfg, T0).unwrap();
    let mut disk = Vec::new();
    settle(&mut r, &mut disk);
    let wid = r.wire_cluster_id();

    let data = encode_app_batch(9, 1, 0, b"ref-payload");
    let data_crc = crc32c_sw(&data);
    let mut ref_batch = Vec::new();
    ref_batch.extend_from_slice(&(1u32 | (1u32 << 30)).to_le_bytes()); // HAS_REFS_FLAG | 1
    ref_batch.extend_from_slice(&9u32.to_le_bytes());
    ref_batch.extend_from_slice(&1u64.to_le_bytes());
    ref_batch.extend_from_slice(&0u64.to_le_bytes());
    ref_batch.push(3); // ENTRY_REF
    ref_batch.extend_from_slice(&8u32.to_le_bytes());
    ref_batch.extend_from_slice(&(data.len() as u32).to_le_bytes());
    ref_batch.extend_from_slice(&data_crc.to_le_bytes());

    let reconfig_batch = encode_reconfig_batch(1, 1, 0, 0, &[0, 1, 2]);

    let mut body = Vec::new();
    body.extend_from_slice(&0u64.to_le_bytes()); // first = Slot(0)
    body.extend_from_slice(&2u32.to_le_bytes()); // 2 proposals: Slot(0) ref + Slot(1) reconfig
    // Proposal 0 (Slot 0)
    body.extend_from_slice(&u64::MAX.to_le_bytes());
    body.extend_from_slice(&9u32.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&0u64.to_le_bytes());
    body.extend_from_slice(&(ref_batch.len() as u32).to_le_bytes());
    body.extend_from_slice(&ref_batch);
    // Proposal 1 (Slot 1: reconfigures to [0, 1, 2], ending outside())
    body.extend_from_slice(&u64::MAX.to_le_bytes());
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&0u64.to_le_bytes());
    body.extend_from_slice(&(reconfig_batch.len() as u32).to_le_bytes());
    body.extend_from_slice(&reconfig_batch);
    // Content (1 entry: DataId(9, 1, 0))
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&9u32.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&0u64.to_le_bytes());
    body.extend_from_slice(&(data.len() as u32).to_le_bytes());
    body.extend_from_slice(&data);

    let rejected_before = r.metrics().messages_rejected;
    r.handle(T0, Input::Message(wire_v5_pkt(wid, 1, 0, 1, SUB_KIND_ENTRIES, &body))).unwrap();
    assert!(r.metrics().messages_rejected > rejected_before);
    settle(&mut r, &mut disk);
    assert_eq!(r.emitted_index(), 2);

    assert!(r.compact(T0, Slot(1), r.core_state()).is_ok());
    settle(&mut r, &mut disk);

    let mut fetch = Vec::new();
    fetch.extend_from_slice(&10u64.to_le_bytes());
    fetch.extend_from_slice(&1u32.to_le_bytes());
    fetch.extend_from_slice(&9u32.to_le_bytes());
    fetch.extend_from_slice(&1u64.to_le_bytes());
    fetch.extend_from_slice(&0u64.to_le_bytes());
    let served_before = r.metrics().fetches_served;
    r.handle(T0, Input::Message(wire_v5_pkt(wid, 1, 0, 1, SUB_KIND_FETCH, &fetch))).unwrap();
    assert_eq!(r.metrics().fetches_served, served_before, "rejected staged entry must not leak kept");
    for a in drain(&mut r) {
        if let Action::Send(o) = a {
            let raw = o.frame.to_bytes();
            if raw.len() > 50 {
                assert_ne!(raw[50], SUB_KIND_DATA);
            }
        }
    }
}

fn reseal_core_state(mut raw: Vec<u8>) -> Bytes {
    raw.extend_from_slice(&crc32c_sw(&raw).to_le_bytes());
    Bytes::from(raw)
}

#[test]
fn core_state_rejects_forged_schedule_generation_and_duplicate_dedup_keys() {
    let mut r = Replica::bootstrap(config(&[0]), T0).unwrap();
    let mut disk = Vec::new();
    settle(&mut r, &mut disk);

    // next == 0 with generation > 0 (Schedule::fits(0) must reject via `bounded`).
    let cs_zero = r.core_state();
    let mut raw_zero = cs_zero[..cs_zero.len() - 4].to_vec();
    raw_zero[50..58].copy_from_slice(&1u64.to_le_bytes());

    r.propose(T0, Bytes::from_static(b"s0")).unwrap();
    settle(&mut r, &mut disk);
    let cs_one = r.core_state();

    let fresh = Replica::bootstrap(config(&[0]), T0).unwrap();
    assert_eq!(
        fresh.can_install_snapshot(Slot(0), &reseal_core_state(raw_zero)),
        Err(Error::InvalidCoreState)
    );

    // next == 1 with epoch == 0, epoch_from == 0, quiet_until == 0, generation == 1.
    let mut raw_one_gen = cs_one[..cs_one.len() - 4].to_vec();
    raw_one_gen[50..58].copy_from_slice(&1u64.to_le_bytes());
    assert_eq!(
        fresh.can_install_snapshot(Slot(0), &reseal_core_state(raw_one_gen)),
        Err(Error::InvalidCoreState)
    );

    // Strip the 32-byte Dedup tail (1 origin, 1 inc, below=1, above=0) and 4-byte CRC.
    let prefix = &cs_one[..cs_one.len() - 36];
    let mut dup_above = prefix.to_vec();
    dup_above.extend_from_slice(&1u32.to_le_bytes());
    dup_above.extend_from_slice(&0u32.to_le_bytes());
    dup_above.extend_from_slice(&1u32.to_le_bytes());
    dup_above.extend_from_slice(&1u64.to_le_bytes());
    dup_above.extend_from_slice(&0u64.to_le_bytes());
    dup_above.extend_from_slice(&2u32.to_le_bytes());
    dup_above.extend_from_slice(&5u64.to_le_bytes());
    dup_above.extend_from_slice(&5u64.to_le_bytes());

    let mut dup_inc = prefix.to_vec();
    dup_inc.extend_from_slice(&1u32.to_le_bytes());
    dup_inc.extend_from_slice(&0u32.to_le_bytes());
    dup_inc.extend_from_slice(&2u32.to_le_bytes());
    for _ in 0..2 {
        dup_inc.extend_from_slice(&1u64.to_le_bytes());
        dup_inc.extend_from_slice(&0u64.to_le_bytes());
        dup_inc.extend_from_slice(&0u32.to_le_bytes());
    }

    let mut dup_origin = prefix.to_vec();
    dup_origin.extend_from_slice(&2u32.to_le_bytes());
    for _ in 0..2 {
        dup_origin.extend_from_slice(&0u32.to_le_bytes());
        dup_origin.extend_from_slice(&1u32.to_le_bytes());
        dup_origin.extend_from_slice(&1u64.to_le_bytes());
        dup_origin.extend_from_slice(&0u64.to_le_bytes());
        dup_origin.extend_from_slice(&0u32.to_le_bytes());
    }

    for malformed in [dup_above, dup_inc, dup_origin] {
        assert_eq!(
            fresh.can_install_snapshot(Slot(0), &reseal_core_state(malformed)),
            Err(Error::InvalidCoreState)
        );
    }
}

#[test]
fn reconfiguring_out_departed_peer_prunes_watch_and_preserves_invariants() {
    let mut rs: Vec<Replica> = (0..3)
        .map(|i| {
            let mut c = config(&[0, 1, 2]);
            c.id = NodeId(i);
            Replica::bootstrap(c, T0).unwrap()
        })
        .collect();
    let mut disks = vec![Vec::new(); 3];
    run_cluster(&mut rs, &mut disks);

    rs[2].propose(T0, Bytes::from_static(b"from-departing")).unwrap();
    run_cluster(&mut rs, &mut disks);

    rs[0].propose_reconfiguration(T0, vec![NodeId(0), NodeId(1)], Vec::new()).unwrap();
    run_cluster(&mut rs, &mut disks);
    for k in 0..70u32 {
        rs[0].propose(T0, Bytes::from(format!("w{k}"))).unwrap();
        run_cluster(&mut rs, &mut disks);
    }
    #[cfg(quepaxa_model)]
    {
        rs[0].check_entries().unwrap();
        rs[1].check_entries().unwrap();
    }

    let snap_through = Slot(rs[0].emitted_index() - 1);
    let snap_state = rs[0].core_state();
    let mut late = Replica::bootstrap(config(&[0, 1, 2]), T0).unwrap();
    let mut late_disk = Vec::new();
    settle(&mut late, &mut late_disk);
    let pkt = wire_v5_pkt(
        late.wire_cluster_id(),
        2,
        0,
        1,
        SUB_KIND_RECORD_REQUEST,
        &record_request_body(0, 2, 0, b"hi"),
    );
    late.handle(T0, Input::Message(pkt)).unwrap();
    settle(&mut late, &mut late_disk);
    assert_eq!(late.install_snapshot(T0, snap_through, snap_state), Ok(true));
    settle(&mut late, &mut late_disk);
    #[cfg(quepaxa_model)]
    late.check_entries().unwrap();
}
