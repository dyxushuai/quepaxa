//! Regression tests for multi-group apply/snapshot/range implicit invariants.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use quepaxa::{Config, Entry, NodeId, ProposalId, Slot, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiShard, MultiShardConfig, ShardId};
use tokio::sync::mpsc as tmpsc;

use super::inbox::WalMailbox;
use super::snapshot_coord::SnapshotCoordinator;
use super::worker::ShardWorker;
use super::{ShardEv, group_config_for};
use crate::client::Reply;
use crate::kv::Kv;
use crate::multi_apply::{GroupMeta, KeyRange, MultiApplier};
use crate::ops::{Applied, RangeReq, Request, Response};
use crate::peer_io::Peers;
use crate::sync::{Arc, Mutex};
use crate::wal::{WalConfig, WalEngine};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("quepaxa-inv-{tag}-{}-{id}", std::process::id()));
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

fn make_single_group_worker(dir: &Path) -> (ShardWorker, WalEngine) {
    let mut wcfg = WalConfig::new(dir.join("wal"));
    wcfg.prefer_io_uring = false;
    let mb = WalMailbox::default();
    let mb_cb = mb.clone();
    let (wal, _) = WalEngine::open(wcfg, move |_, bid, ok| mb_cb.push(bid, ok)).unwrap();
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut applier = MultiApplier::new();
    let base = Config::new([1; 16], NodeId(0), vec![NodeId(0)], [1; 32]);
    let gid = GroupId(1);
    shard.create_group(Timestamp(0), GroupSpec::new(gid, group_config_for(&base, gid))).unwrap();
    applier.register_group(gid, NodeId(0), None);
    let (tx, _rx) = tmpsc::channel(64);
    let worker = ShardWorker::new(
        ShardId(0),
        1,
        shard,
        applier,
        wal.clone(),
        mb,
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(Default::default())),
        Arc::new(vec![tx]),
        dir.to_path_buf(),
        base,
    );
    (worker, wal)
}

#[test]
fn aborted_multi_chunk_absorb_does_not_resurrect_deleted_keys() {
    let mut applier = MultiApplier::new();
    let target_meta =
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) }, ..Default::default() };
    applier.register_group_with_meta(GroupId(1), NodeId(0), None, target_meta);

    let make_entry =
        |id: u64, req: Request| Entry::new(NodeId(0), 1, ProposalId(id), Bytes::from(req.encode()));

    // Attempt 1: chunk 0 (is_last = false) carries key "z" (later deleted before retry).
    let chunk0_v1 = Request::AbsorbChunk {
        source: 2,
        attempt: 1,
        part: 0,
        is_last: false,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"z".to_vec(), b"deleted-later".to_vec())],
    };
    let evs = applier.on_commit(GroupId(1), 0, &[make_entry(1, chunk0_v1)]);
    assert!(evs.is_empty());
    assert!(applier.has_staged_absorbs(GroupId(1)));
    assert_eq!(applier.group_range(GroupId(1)).unwrap().end, Some(b"m".to_vec()));

    // Out-of-order chunk part=2 (skipping part=1) must be ignored.
    let bad_part = Request::AbsorbChunk {
        source: 2,
        attempt: 1,
        part: 2,
        is_last: true,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"w".to_vec(), b"bad".to_vec())],
    };
    assert!(applier.on_commit(GroupId(1), 1, &[make_entry(2, bad_part)]).is_empty());
    assert!(!applier.has_absorbed_source(GroupId(1), GroupId(2)));

    // Retry after abort: source deleted "z" and kept only "p" and "q" across part 0 and part 1.
    let retry0 = Request::AbsorbChunk {
        source: 2,
        attempt: 2,
        part: 0,
        is_last: false,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"p".to_vec(), b"alive".to_vec())],
    };
    let retry1 = Request::AbsorbChunk {
        source: 2,
        attempt: 2,
        part: 1,
        is_last: true,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"q".to_vec(), b"also-alive".to_vec())],
    };
    assert!(applier.on_commit(GroupId(1), 2, &[make_entry(3, retry0)]).is_empty());
    let evs = applier.on_commit(GroupId(1), 3, &[make_entry(4, retry1)]);
    assert_eq!(evs.len(), 1);
    assert!(!applier.has_staged_absorbs(GroupId(1)));
    assert!(applier.has_absorbed_source(GroupId(1), GroupId(2)));
    assert_eq!(applier.group_range(GroupId(1)).unwrap().end, None);

    // Key "z" from aborted attempt 1 must NOT be resurrected; "p" and "q" must exist.
    let read_len = |applier: &MultiApplier, key: &[u8]| match applier.read(GroupId(1), &RangeReq::key(key)) {
        Some(Reply::Done(Applied { response: Response::Range { kvs, .. }, .. })) => kvs.len(),
        other => panic!("unexpected read reply for {key:?}: {other:?}"),
    };
    assert_eq!(read_len(&applier, b"z"), 0);
    assert_eq!(read_len(&applier, b"p"), 1);
    assert_eq!(read_len(&applier, b"q"), 1);
}

#[test]
fn degenerate_split_at_range_start_and_out_of_range_inverted_span_rejected() {
    let right = KeyRange { start: b"m".to_vec(), end: None };
    assert!(!right.can_split_at(b"m"), "splitting at range.start would create an empty parent range");
    assert!(right.can_split_at(b"n"));
    assert!(right.can_split_at(b""));

    let left = KeyRange { start: b"a".to_vec(), end: Some(b"m".to_vec()) };
    assert!(!left.contains_delete_range(b"z", b"y"), "inverted span outside range must be rejected");
    assert!(left.contains_delete_range(b"c", b"b"), "inverted span starting inside range is a valid no-op");
}

#[test]
fn peer_snapshot_saved_syncs_frozen_groups() {
    use quepaxa::{Action, Input, Replica};

    let dir = TempDir::new("snap-sync-frozen");
    let (mut worker, wal) = make_single_group_worker(&dir.0);
    let frozen = Arc::new(Mutex::new(BTreeSet::new()));
    worker.set_frozen_groups(frozen.clone());

    // Build two valid core states at through=Slot(0) and through=Slot(1) from a donor replica.
    let donor_cfg = group_config_for(&worker.base_cfg, GroupId(1));
    let mut donor = Replica::bootstrap(donor_cfg, Timestamp(0)).unwrap();
    let drive = |r: &mut Replica, ts: u64| {
        let mut out = Vec::new();
        loop {
            out.clear();
            r.poll_actions(&mut out);
            let mut progressed = false;
            for a in out.drain(..) {
                if let Action::Persist { id, .. } = a {
                    r.handle(Timestamp(ts), Input::Persisted(id)).unwrap();
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }
    };
    drive(&mut donor, 1);
    donor.propose(Timestamp(2), Bytes::from_static(b"a")).unwrap();
    drive(&mut donor, 3);
    assert_eq!(donor.emitted_index(), 1);
    let core0 = donor.core_state();

    donor.propose(Timestamp(4), Bytes::from_static(b"b")).unwrap();
    drive(&mut donor, 5);
    assert_eq!(donor.emitted_index(), 2);
    let core1 = donor.core_state();

    let meta = GroupMeta { frozen_for_merge: Some((2, 0)), ..Default::default() };
    worker.step(ShardEv::PeerSnapshotSaved {
        group: GroupId(1),
        through: Slot(0),
        core: core0,
        kv: Kv::default(),
        meta,
        bytes: Bytes::from_static(b"snap"),
        saved: Ok(true),
    });
    assert!(frozen.lock().unwrap().contains(&GroupId(1)));

    let unfrozen = GroupMeta { frozen_for_merge: None, ..Default::default() };
    worker.step(ShardEv::PeerSnapshotSaved {
        group: GroupId(1),
        through: Slot(1),
        core: core1,
        kv: Kv::default(),
        meta: unfrozen,
        bytes: Bytes::from_static(b"snap2"),
        saved: Ok(true),
    });
    assert!(!frozen.lock().unwrap().contains(&GroupId(1)));
    wal.shutdown();
}

#[test]
fn staged_absorb_survives_snapshot_compaction_and_follower_install() {
    let mut leader = MultiApplier::new();
    let mut follower = MultiApplier::new();
    let range =
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) }, ..Default::default() };
    leader.register_group_with_meta(GroupId(1), NodeId(0), None, range.clone());
    follower.register_group_with_meta(GroupId(1), NodeId(1), None, range);

    let chunk0 = Request::AbsorbChunk {
        source: 2,
        attempt: 1,
        part: 0,
        is_last: false,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"n1".to_vec(), b"v1".to_vec())],
    };
    let e0 = Entry::new(NodeId(0), 1, ProposalId(1), Bytes::from(chunk0.encode()));
    assert!(leader.on_commit(GroupId(1), 0, &[e0]).is_empty());
    assert!(leader.has_staged_absorbs(GroupId(1)));

    // Snapshot while part 0 is staged: compaction is safe and follower recovers exact staged state.
    let (snap_kv, snap_meta) = leader.snapshot_kv_and_meta(GroupId(1)).unwrap();
    let encoded = crate::multi_apply::encode_group_snapshot_from_kv(0, b"core", &snap_kv, &snap_meta);
    let (decoded_snap, decoded_meta) =
        crate::multi_apply::decode_group_snapshot(&Bytes::from(encoded)).unwrap();
    assert_eq!(decoded_meta, snap_meta);
    follower.install_snapshot(GroupId(1), decoded_snap.through, decoded_snap.kv, decoded_meta);
    assert!(follower.has_staged_absorbs(GroupId(1)));

    let chunk1 = Request::AbsorbChunk {
        source: 2,
        attempt: 1,
        part: 1,
        is_last: true,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"z1".to_vec(), b"v2".to_vec())],
    };
    let e1 = Entry::new(NodeId(0), 1, ProposalId(2), Bytes::from(chunk1.encode()));
    assert_eq!(leader.on_commit(GroupId(1), 1, std::slice::from_ref(&e1)).len(), 1);
    assert_eq!(follower.on_commit(GroupId(1), 1, &[e1]).len(), 1);
    assert!(!leader.has_staged_absorbs(GroupId(1)));
    assert!(!follower.has_staged_absorbs(GroupId(1)));
    let mut leader_kv = leader.export_kv_pairs(GroupId(1));
    let mut follower_kv = follower.export_kv_pairs(GroupId(1));
    leader_kv.sort();
    follower_kv.sort();
    assert_eq!(leader_kv, follower_kv);
    assert_eq!(follower_kv, vec![(b"n1".to_vec(), b"v1".to_vec()), (b"z1".to_vec(), b"v2".to_vec())]);
}
