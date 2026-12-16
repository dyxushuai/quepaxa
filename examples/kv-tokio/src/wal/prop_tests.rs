//! Property-based tests for `QWAL v1`, `QTMB v1`, `chunk_reloc_groups`, and
//! `should_relocate_pinned` (Gap 10).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use proptest::prelude::*;
use quepaxa::{Frame, PersistId};
use quepaxa_multi::{GroupId, ShardId};

use super::format::{BatchGroupRef, EncodedBatch, scan_segment_bytes_with_tail};
use super::recovery::{chunk_reloc_groups, should_relocate_pinned};
use super::tombstones::{load_tombstones, save_tombstones};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("qpx-wal-prop-{tag}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// `QWAL v1`: arbitrary encoded multi-group batches round-trip through
    /// `scan_segment_bytes_with_tail` and detect any single-bit flip in non-tail mode.
    #[test]
    fn qwal_v1_round_trip_and_non_tail_bitflip_rejection(
        shard in 0u32..16,
        batch_id in any::<u64>(),
        groups in proptest::collection::vec(
            (1u64..16, any::<u64>(), any::<bool>(), proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..64), 0..4)),
            1..5,
        ),
        bit_seed in any::<usize>(),
    ) {
        let frames: Vec<Vec<Frame>> = groups
            .iter()
            .map(|(_, _, _, recs)| recs.iter().map(|r| Frame::from_bytes(Bytes::copy_from_slice(r))).collect())
            .collect();
        let refs: Vec<BatchGroupRef<'_>> = groups
            .iter()
            .zip(&frames)
            .map(|((gid, pid, replace, _), recs)| BatchGroupRef {
                group: GroupId(*gid),
                persist_id: PersistId(*pid),
                replace: *replace,
                removed: false,
                records: recs,
            })
            .collect();

        let enc = EncodedBatch::encode(ShardId(shard), batch_id, 0, refs).unwrap();
        let mut seg = Vec::new();
        for s in enc.io_slices() {
            seg.extend_from_slice(&s);
        }

        let (scanned, valid_end, _) = scan_segment_bytes_with_tail(&seg, false).unwrap();
        prop_assert_eq!(valid_end, enc.aligned_len());
        prop_assert_eq!(scanned.len(), 1);
        prop_assert_eq!(scanned[0].shard_id, ShardId(shard));
        prop_assert_eq!(scanned[0].batch_id, batch_id);
        prop_assert_eq!(scanned[0].groups.len(), groups.len());
        for (got, (gid, _pid, replace, recs)) in scanned[0].groups.iter().zip(&groups) {
            prop_assert_eq!(got.group, GroupId(*gid));
            prop_assert_eq!(got.replace, *replace);
            let got_vecs: Vec<Vec<u8>> = got.records.iter().map(|b| b.to_vec()).collect();
            prop_assert_eq!(&got_vecs, recs);
        }

        // Flip any bit in the non-padding bytes (header + payload + trailer); non-tail scan must fail.
        let active_len = seg.len().min(40 + 4);
        let bit = bit_seed % (active_len * 8);
        let mut corrupt = seg.clone();
        corrupt[bit / 8] ^= 1u8 << (bit % 8);
        prop_assert!(scan_segment_bytes_with_tail(&corrupt, false).is_err());
    }

    /// `QTMB v1`: arbitrary tombstone sets round-trip durably and reject single-bit corruption.
    #[test]
    fn qtmb_v1_round_trip_and_corruption_rejection(
        ids in proptest::collection::btree_set(any::<u64>(), 0..32),
        bit_seed in any::<usize>(),
    ) {
        let dir = TempDir::new("qtmb");
        let set: BTreeSet<GroupId> = ids.into_iter().map(GroupId).collect();
        save_tombstones(&dir.0, &set).unwrap();
        let loaded = load_tombstones(&dir.0).unwrap();
        prop_assert_eq!(loaded, set);

        let path = dir.0.join("tombstones.bin");
        let mut raw = std::fs::read(&path).unwrap();
        let bit = bit_seed % (raw.len() * 8);
        raw[bit / 8] ^= 1u8 << (bit % 8);
        std::fs::write(&path, &raw).unwrap();
        prop_assert!(load_tombstones(&dir.0).is_err());
    }

    /// `chunk_reloc_groups` conserves every record of every group in exact order, marks `first`
    /// exactly once per non-empty group, and never drops or duplicates records.
    #[test]
    fn chunk_reloc_groups_conserves_all_records_in_order(
        groups in proptest::collection::vec(
            (1u64..32, proptest::collection::vec(1usize..=256, 1..8)),
            1..6,
        ),
        max_reloc in 64usize..=512,
    ) {
        let frames_by_group: Vec<(GroupId, Vec<Frame>)> = groups
            .iter()
            .enumerate()
            .map(|(gi, (gid, lens))| {
                let fs = lens
                    .iter()
                    .enumerate()
                    .map(|(ri, &len)| Frame::from_bytes(Bytes::from(vec![(gi * 17 + ri) as u8; len])))
                    .collect();
                (GroupId(*gid), fs)
            })
            .collect();
        let chunks = chunk_reloc_groups(&frames_by_group, max_reloc);
        let mut reconstructed: Vec<Vec<Bytes>> = vec![Vec::new(); frames_by_group.len()];
        let mut first_count = vec![0usize; frames_by_group.len()];
        for chunk in chunks {
            prop_assert!(!chunk.is_empty());
            for (g_idx, is_first, s, e) in chunk {
                prop_assert!(s < e);
                if is_first {
                    first_count[g_idx] += 1;
                    prop_assert_eq!(s, 0);
                }
                for f in &frames_by_group[g_idx].1[s..e] {
                    reconstructed[g_idx].push(f.to_bytes());
                }
            }
        }
        for (i, (_, orig)) in frames_by_group.iter().enumerate() {
            prop_assert_eq!(first_count[i], 1);
            let expected: Vec<Bytes> = orig.iter().map(Frame::to_bytes).collect();
            prop_assert_eq!(&reconstructed[i], &expected);
        }
    }

    /// `should_relocate_pinned` returns `false` whenever relocating `pinned` would write at least
    /// as many segments as could be reclaimed before the next pin or head.
    #[test]
    fn should_relocate_pinned_prevents_net_zero_relocation_churn(
        n_segs in 2usize..=16,
        pinned_bytes in 64 * 1024u64..=1024 * 1024,
        other_pin_offset in 1usize..=16,
    ) {
        let seg_size = 64 * 1024u64;
        let segments: VecDeque<u64> = (1..=(n_segs as u64)).collect();
        let head_seq = n_segs as u64;
        let mut group_pins = BTreeMap::new();
        group_pins.insert(GroupId(1), 1);
        let mut group_live_bytes = BTreeMap::new();
        group_live_bytes.insert(GroupId(1), pinned_bytes);
        if other_pin_offset < n_segs {
            group_pins.insert(GroupId(2), (other_pin_offset as u64) + 1);
            group_live_bytes.insert(GroupId(2), 1024);
        }
        let pinned = BTreeSet::from([GroupId(1)]);
        let decision = should_relocate_pinned(
            &segments,
            &group_pins,
            &group_live_bytes,
            &pinned,
            seg_size,
            head_seq,
        );
        let max_reloc = seg_size / 2;
        let reloc_segs = pinned_bytes.div_ceil(max_reloc) as usize;
        let reclaimable = other_pin_offset.min(n_segs - 1);
        prop_assert_eq!(decision, reloc_segs < reclaimable);
    }
}
