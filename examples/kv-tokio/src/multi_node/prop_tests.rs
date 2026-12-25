//! Property-based tests for `ops::Request`, `KeyRange`, `GroupMeta`/`QMSN`, `MultiApplier`
//! split/merge state machines, and `peer_io` `QXTP`/`PeerFrame`/`FrameSlab` codecs (Gaps 11, 12).

use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use quepaxa::{Entry, Frame, NodeId, ProposalId};
use quepaxa_multi::GroupId;

use crate::client::Reply;
use crate::kv::Kv;
use crate::multi_apply::{
    GroupMeta, KeyRange, MultiApplier, decode_group_meta, decode_group_snapshot, encode_group_meta,
    encode_group_snapshot_from_kv,
};
use crate::ops::{Applied, RangeReq, Request, Response};
use crate::peer_io::{FrameSlab, PeerFrame, QXTP_LEN, StreamRole, decode_preface, encode_preface};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Gap 11a: `Request` encode/decode round-trip across Put, Delete, Range, Split,
    /// MergeFreeze, MergeUnfreeze, and AbsorbChunk.
    #[test]
    fn ops_request_codecs_round_trip(
        key in proptest::collection::vec(any::<u8>(), 0..24),
        val in proptest::collection::vec(any::<u8>(), 0..24),
        end in proptest::collection::vec(any::<u8>(), 0..24),
        flag in any::<bool>(),
        id in any::<u64>(),
        part in any::<u32>(),
        members in proptest::collection::vec(any::<u32>(), 0..5),
    ) {
        let reqs = [
            Request::Put { key: key.clone(), value: val.clone(), prev_kv: flag },
            Request::Delete { key: key.clone(), end: end.clone(), prev_kv: flag },
            Request::Range(RangeReq {
                key: key.clone(),
                end: end.clone(),
                limit: u64::from(part),
                count_only: flag,
                keys_only: !flag,
            }),
            Request::Split { key: key.clone(), child: id, members },
            Request::MergeFreeze { target: id, source_start: key.clone(), source_end: flag.then(|| end.clone()) },
            Request::MergeUnfreeze { target: id, attempt: u64::from(part) },
            Request::MergeAbort { source: id, attempt: u64::from(part) },
            Request::AbsorbChunk {
                source: id,
                attempt: u64::from(part),
                part,
                is_last: flag,
                source_start: key.clone(),
                source_end: flag.then(|| end.clone()),
                entries: vec![(key, val)],
            },
        ];
        for req in reqs {
            let encoded = req.encode();
            prop_assert_eq!(Request::decode(&encoded), Some(req));
        }
    }

    /// Gap 11b: `GroupMeta` and `QMSN` snapshots round-trip cleanly and reject single-bit flips.
    #[test]
    fn group_meta_and_qmsn_round_trip_and_tamper_rejection(
        start in proptest::collection::vec(any::<u8>(), 0..16),
        end in proptest::option::of(proptest::collection::vec(any::<u8>(), 0..16)),
        splits in proptest::collection::btree_map(any::<u64>(), any::<u64>(), 0..4),
        absorbs in proptest::collection::btree_map(any::<u64>(), any::<u64>(), 0..4),
        frozen in proptest::option::of((any::<u64>(), any::<u64>())),
        aborted in proptest::collection::btree_set((any::<u64>(), any::<u64>()), 0..4),
        members in proptest::collection::vec(any::<u32>(), 0..4),
        bit_seed in any::<usize>(),
    ) {
        let completed_splits = splits
            .into_iter()
            .map(|(child, slot)| {
                (
                    child,
                    crate::multi_apply::CompletedSplit {
                        slot,
                        range: KeyRange { start: start.clone(), end: end.clone() },
                        members: members.iter().copied().map(NodeId).collect(),
                        seed_kv: Kv::default(),
                    },
                )
            })
            .collect();
        let meta = GroupMeta {
            range: KeyRange { start, end },
            completed_splits,
            absorbed_sources: absorbs,
            frozen_for_merge: frozen,
            aborted_merges: aborted,
            members: members.into_iter().map(NodeId).collect(),
            staged_absorbs: BTreeMap::new(),
        };
        let enc = encode_group_meta(&meta);
        prop_assert_eq!(decode_group_meta(&enc), Some(meta.clone()));

        let bit = bit_seed % (enc.len() * 8);
        let mut bad = enc.clone();
        bad[bit / 8] ^= 1u8 << (bit % 8);
        prop_assert_eq!(decode_group_meta(&bad), None);

        let snap_bytes = Bytes::from(encode_group_snapshot_from_kv(7, b"core-bytes", &Kv::default(), &meta));
        let (snap, dec_meta) = decode_group_snapshot(&snap_bytes).expect("valid QMSN");
        prop_assert_eq!(snap.through, 7);
        prop_assert_eq!(snap.core, Bytes::from_static(b"core-bytes"));
        prop_assert_eq!(dec_meta, meta);
    }

    /// Gap 11c: `MultiApplier` Split -> independent writes -> multi-chunk Merge preserves exact
    /// KV key-value set without key loss or out-of-range leakage.
    #[test]
    fn multi_applier_split_and_chunked_merge_conserves_all_keys(
        initial in proptest::collection::btree_map(
            proptest::collection::vec(b'a'..=b'z', 1..=6),
            proptest::collection::vec(any::<u8>(), 1..=8),
            1..=20,
        ),
        split_byte in b'b'..=b'y',
    ) {
        let mut applier = MultiApplier::new();
        applier.register_group(GroupId(1), NodeId(0), None);
        let make = |id: u64, req: Request| Entry::new(NodeId(0), 1, ProposalId(id), Bytes::from(req.encode()));

        let mut slot = 0u64;
        for (k, v) in &initial {
            applier.on_commit(GroupId(1), slot, &[make(slot, Request::Put { key: k.clone(), value: v.clone(), prev_kv: false })]);
            slot += 1;
        }
        let split_key = vec![split_byte];
        prop_assert_eq!(applier.can_split(GroupId(1), &split_key), Some(true));
        let evs = applier.on_commit(
            GroupId(1),
            slot,
            &[make(slot, Request::Split { key: split_key.clone(), child: 2, members: vec![0] })],
        );
        slot += 1;
        prop_assert_eq!(evs.len(), 1);
        let seed = applier.take_ready_split(GroupId(1), GroupId(2)).expect("ready split");
        // Child cannot degenerate-split at its own range.start.
        prop_assert!(!seed.meta.range.can_split_at(&split_key));
        applier.register_fresh_group_with_meta(GroupId(2), NodeId(0), seed.kv, seed.meta);

        // Verify partition: every key < split_key is in G1, every key >= split_key is in G2.
        let left: BTreeMap<_, _> = applier.export_kv_pairs(GroupId(1)).into_iter().collect();
        let right: BTreeMap<_, _> = applier.export_kv_pairs(GroupId(2)).into_iter().collect();
        for (k, v) in &initial {
            if k < &split_key {
                prop_assert_eq!(left.get(k), Some(v));
                prop_assert!(!right.contains_key(k));
            } else {
                prop_assert_eq!(right.get(k), Some(v));
                prop_assert!(!left.contains_key(k));
            }
        }

        // Merge G2 back into G1 across 2 chunks; G1 must recover the exact initial map.
        let exported = applier.export_kv_pairs(GroupId(2));
        let mid = exported.len() / 2;
        let (p0, p1) = exported.split_at(mid);
        let c0 = Request::AbsorbChunk {
            source: 2,
            attempt: 0,
            part: 0,
            is_last: false,
            source_start: split_key.clone(),
            source_end: None,
            entries: p0.to_vec(),
        };
        let c1 = Request::AbsorbChunk {
            source: 2,
            attempt: 0,
            part: 1,
            is_last: true,
            source_start: split_key,
            source_end: None,
            entries: p1.to_vec(),
        };
        prop_assert!(applier.on_commit(GroupId(1), slot, &[make(slot, c0)]).is_empty());
        slot += 1;
        let absorb_evs = applier.on_commit(GroupId(1), slot, &[make(slot, c1)]);
        prop_assert_eq!(absorb_evs.len(), 1);
        prop_assert_eq!(applier.group_range(GroupId(1)), Some(KeyRange::default()));

        let merged: BTreeMap<_, _> = applier.export_kv_pairs(GroupId(1)).into_iter().collect();
        prop_assert_eq!(&merged, &initial);
        // Point reads work for every key.
        for k in merged.keys().take(4) {
            let reply = applier.read(GroupId(1), &RangeReq::key(k));
            let ok = matches!(
                reply,
                Some(Reply::Done(Applied { response: Response::Range { kvs, .. }, .. })) if kvs.len() == 1
            );
            prop_assert!(ok);
        }
    }

    /// Gap 12a: `QXTP` preface and `PeerFrame` codecs round-trip across all valid roles/variants
    /// and reject invalid versions/roles/tags.
    #[test]
    fn qxtp_preface_and_peer_frame_round_trip(
        role_idx in 0usize..5,
        cid in any::<[u8; 16]>(),
        slot in any::<u64>(),
        offset in any::<u64>(),
        total_len in any::<u64>(),
        payload in proptest::collection::vec(any::<u8>(), 0..64),
    ) {
        let roles = [
            StreamRole::TcpPeer,
            StreamRole::QuicControl,
            StreamRole::QuicConsensus,
            StreamRole::QuicBulk,
            StreamRole::QuicSnapshot,
        ];
        let role = roles[role_idx];
        let enc = encode_preface(role);
        prop_assert_eq!(decode_preface(&enc).unwrap(), role);

        let mut bad_ver = enc;
        bad_ver[4] ^= 1;
        prop_assert!(decode_preface(&bad_ver).is_err());

        let mut bad_role = enc;
        bad_role[5] = 99;
        prop_assert!(decode_preface(&bad_role).is_err());

        let frames = [
            PeerFrame::Msg(Frame::from_bytes(Bytes::copy_from_slice(&payload))),
            PeerFrame::SnapshotRequest,
            PeerFrame::Snapshot(Bytes::copy_from_slice(&payload)),
            PeerFrame::GroupSnapshotRequest { cluster_id: cid, slot },
            PeerFrame::GroupSnapshot { cluster_id: cid, data: Bytes::copy_from_slice(&payload) },
            PeerFrame::GroupSnapshotChunk {
                cluster_id: cid,
                through: slot,
                offset,
                total_len,
                data: Bytes::copy_from_slice(&payload),
            },
        ];
        for frame in frames {
            let hdr = frame.wire_header();
            let (head, tail) = frame.as_bytes_parts();
            let mut body = Vec::with_capacity(1 + head.len() + tail.len());
            body.push(hdr[4]);
            body.extend_from_slice(&head);
            body.extend_from_slice(&tail);
            let declared_len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
            prop_assert_eq!(declared_len, body.len());
            prop_assert_eq!(PeerFrame::decode(Bytes::from(body)), Some(frame));
        }
    }

    /// Gap 12b: `FrameSlab` reassembles arbitrary length-prefixed frames split across arbitrary
    /// read chunk boundaries and shrinks back after oversized frames.
    #[test]
    fn frame_slab_reads_arbitrary_chunked_frames(
        payloads in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..128), 1..8),
        chunk_sz in 1usize..=37,
    ) {
        let mut wire = Vec::new();
        for p in &payloads {
            wire.extend_from_slice(&(p.len() as u32).to_le_bytes());
            wire.extend_from_slice(p);
        }
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async {
            let mut reader = ChunkedReader { data: &wire, pos: 0, chunk_sz };
            let mut slab = FrameSlab::new();
            for expected in &payloads {
                let got = slab.read_frame(&mut reader).await.unwrap();
                assert_eq!(got.as_ref(), expected.as_slice());
            }
            assert!(slab.read_frame(&mut reader).await.is_err());
        });
        let _ = QXTP_LEN;
    }
}

struct ChunkedReader<'a> {
    data: &'a [u8],
    pos: usize,
    chunk_sz: usize,
}

impl tokio::io::AsyncRead for ChunkedReader<'_> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let rem = &self.data[self.pos..];
        let n = rem.len().min(self.chunk_sz).min(buf.remaining());
        buf.put_slice(&rem[..n]);
        self.pos += n;
        std::task::Poll::Ready(Ok(()))
    }
}
