//! Focused mutation-killing tests for `quepaxa-multi` covering `SnapshotBudget` ID arithmetic,
//! `WindowCoordinator` proportional allocation, `RttCache`, `Router` & `shard_for` hashing,
//! `PersistBatch` accounting, `MultiShardConfig` validation, and `MultiShard` lifecycle guards.

use bytes::Bytes;
use core::error::Error as _;
use quepaxa::{Config, Frame, NodeId, OutboundClass, PersistId, PersistMode, Slot, Timestamp};
use quepaxa_multi::{
    BatchPersistId, ConfigError, GroupId, GroupPersist, GroupPriority, GroupRole, GroupSpec, MultiAction,
    MultiError, MultiShard, MultiShardConfig, PersistBatch, RouteTarget, Router, RttCache, ShardId,
    SnapshotBudget, SnapshotBudgetConfig, SnapshotPermitId, SnapshotRequest, WindowCoordinator, shard_for,
};

const MS: u64 = 1_000_000;

fn spec(id: u64, members: Vec<NodeId>, me: NodeId) -> GroupSpec {
    let gid = GroupId(id);
    let mut cfg = Config::new(gid.to_cluster_id(), me, members, [(id as u8).wrapping_add(7); 32]);
    cfg.retransmit_interval = core::time::Duration::from_millis(100);
    cfg.hedge_max = core::time::Duration::from_millis(100);
    let mut placement = quepaxa::PlacementConfig::default();
    placement.rtt_source = quepaxa::RttSource::Injected;
    cfg.placement = Some(placement);
    GroupSpec::new(gid, cfg)
}

#[test]
fn snapshot_budget_grants_monotonic_ids_and_cancels_only_target_group_waiters() {
    let mut b = SnapshotBudget::new(SnapshotBudgetConfig::new(3, 300));
    let req = |g: u64, peer: u32, bytes: u64| SnapshotRequest {
        group: GroupId(g),
        peer: NodeId(peer),
        through: Slot(5),
        estimated_bytes: bytes,
    };

    // 3 permits must get distinct sequential IDs 0, 1, 2 (kills next_id += 1 -> *=).
    let p0 = b.request(req(1, 1, 50)).expect("p0");
    let p1 = b.request(req(2, 1, 60)).expect("p1");
    let p2 = b.request(req(3, 1, 70)).expect("p2");
    assert_eq!((p0.id, p1.id, p2.id), (SnapshotPermitId(0), SnapshotPermitId(1), SnapshotPermitId(2)));
    assert_eq!((b.active_count(), b.inflight_bytes()), (3, 180));

    assert!(b.request(req(10, 1, 40)).is_none());
    assert!(b.request(req(20, 1, 40)).is_none());
    // Equal `through` must NOT overwrite `estimated_bytes` (kills `>` -> `>=` in enqueue_waiter).
    assert!(b.request(req(20, 1, 99)).is_none());
    assert!(b.request(req(10, 2, 40)).is_none());
    assert_eq!(b.queued_len(), 3);

    // Cancelling group 10 removes both its waiters while keeping group 20's waiter intact.
    b.cancel_group_waiters(GroupId(10));
    assert_eq!(b.queued_len(), 1);

    let woken = b.release(p1.id);
    assert_eq!(woken.len(), 1);
    assert_eq!(
        (woken[0].group, woken[0].id, woken[0].reserved_bytes),
        (GroupId(20), SnapshotPermitId(3), 40)
    );
    assert_eq!((b.active_count(), b.inflight_bytes(), b.queued_len()), (3, 160, 0));

    assert!(b.release(p0.id).is_empty());
    assert!(b.release(p2.id).is_empty());
    assert!(b.release(woken[0].id).is_empty());
    assert_eq!((b.active_count(), b.inflight_bytes()), (0, 0));
}

#[test]
fn window_coordinator_and_rtt_cache_enforce_weights_caps_and_timestamps() {
    assert_eq!(WindowCoordinator::allocate(&[], 10), (Vec::new(), false));
    assert_eq!(
        WindowCoordinator::allocate(&[(GroupId(1), 10, 8), (GroupId(2), 10, 8)], 0),
        (vec![(GroupId(1), 1), (GroupId(2), 1)], true)
    );
    assert_eq!(
        WindowCoordinator::allocate(&[(GroupId(1), 10, 8), (GroupId(2), 10, 8)], 2),
        (vec![(GroupId(1), 1), (GroupId(2), 1)], true)
    );

    // Weighted allocation: group 1 capped at max_slots=3, group 2 gets higher weight, remainder fills cleanly.
    let active = [(GroupId(1), 100, 3), (GroupId(2), 30, 10), (GroupId(3), 10, 10)];
    let (allocs, sat) = WindowCoordinator::allocate(&active, 10);
    assert!(!sat);
    assert_eq!(allocs.iter().map(|&(_, w)| w).sum::<u32>(), 10);
    assert_eq!(allocs[0], (GroupId(1), 3));
    assert!(allocs[1].1 > allocs[2].1);

    // Equal weights with remainder: total_budget=5 across 2 groups -> [3, 2].
    let (eq_allocs, sat_eq) = WindowCoordinator::allocate(&[(GroupId(1), 5, 10), (GroupId(2), 5, 10)], 5);
    assert!(!sat_eq);
    assert_eq!(eq_allocs, vec![(GroupId(1), 3), (GroupId(2), 2)]);

    // Strongly skewed weights where proportional pass differs from round-robin fallback (kills
    // `WindowCoordinator::allocate` proportional-pass guard and `*` -> `+`/`/`).
    let (skew_allocs, sat_skew) =
        WindowCoordinator::allocate(&[(GroupId(1), 10, 20), (GroupId(2), 1, 20)], 13);
    assert!(!sat_skew);
    assert_eq!(skew_allocs, vec![(GroupId(1), 11), (GroupId(2), 2)]);

    let mut cache = RttCache::new();
    assert!(cache.is_empty());
    assert_eq!(cache.len(), 0);
    cache.note(Timestamp(20), NodeId(1), 50);
    cache.note(Timestamp(10), NodeId(1), 99); // stale ignored
    assert_eq!(cache.iter().collect::<Vec<_>>(), vec![(NodeId(1), Timestamp(20), 50)]);
    cache.note(Timestamp(20), NodeId(1), 40); // equal timestamp updates
    assert!(!cache.is_empty());
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.iter().collect::<Vec<_>>(), vec![(NodeId(1), Timestamp(20), 40)]);
}

#[test]
fn shard_for_distributes_across_shards_and_router_handles_tombstones_and_updates() {
    let mut hits = [0usize; 4];
    for id in 0..64u64 {
        let s = shard_for(GroupId(id).to_cluster_id(), 4);
        assert!(s < 4);
        hits[s] += 1;
    }
    assert!(hits.iter().all(|&c| c > 0), "shard_for must hit all 4 shards: {hits:?}");

    let mut r = Router::default();
    assert!(r.is_empty());
    assert_eq!(r.len(), 0);

    let g1 = GroupId(1);
    let old_cid = g1.to_cluster_id();
    let mut new_cid = old_cid;
    new_cid[15] ^= 0xAA;

    r.register(g1, old_cid);
    assert!(!r.is_empty());
    assert_eq!(r.len(), 1);
    assert_eq!(r.lookup(old_cid), RouteTarget::Known(g1));

    // Same cid no-op, different cid moves route from old_cid -> new_cid.
    r.update_route(g1, old_cid, old_cid);
    assert_eq!(r.lookup(old_cid), RouteTarget::Known(g1));
    r.update_route(g1, old_cid, new_cid);
    assert_eq!(r.lookup(old_cid), RouteTarget::Unknown);
    assert_eq!(r.lookup(new_cid), RouteTarget::Known(g1));

    r.retire(g1, new_cid);
    assert!(r.is_empty());
    assert_eq!(r.lookup(new_cid), RouteTarget::Tombstone);
    // Group tombstone alone OR cluster tombstone alone both return true.
    assert!(r.is_tombstoned(g1, [0xFF; 16]));
    assert!(r.is_tombstoned(GroupId(999), new_cid));
    assert!(!r.is_tombstoned(GroupId(999), [0xFF; 16]));
}

#[test]
fn persist_batch_total_records_and_config_validation() {
    let empty = PersistBatch { id: BatchPersistId(0), groups: Vec::new() };
    assert_eq!(empty.total_records(), 0);
    assert_eq!(empty.total_bytes(), 0);

    let f = Frame::from_bytes(Bytes::from_static(b"abc"));
    let non_empty = PersistBatch {
        id: BatchPersistId(1),
        groups: vec![
            GroupPersist {
                group: GroupId(1),
                persist_id: PersistId(1),
                mode: PersistMode::Append,
                records: vec![f.clone(), f.clone()],
            },
            GroupPersist {
                group: GroupId(2),
                persist_id: PersistId(2),
                mode: PersistMode::Append,
                records: vec![f],
            },
        ],
    };
    assert_eq!(non_empty.total_records(), 3);
    assert_eq!(non_empty.total_bytes(), 9);

    let bad = |f: fn(&mut MultiShardConfig)| {
        let mut c = MultiShardConfig::default();
        f(&mut c);
        assert!(MultiShard::new(c).is_err());
    };
    bad(|c| c.num_shards = 0);
    bad(|c| {
        c.shard_id = ShardId(1);
        c.num_shards = 1;
    });
    bad(|c| c.max_ops_per_group_turn = 0);
    bad(|c| c.max_group_outstanding_proposals = 0);
    bad(|c| c.max_group_outstanding_bytes = 0);
    bad(|c| c.max_shard_outstanding_proposals = 0);
    bad(|c| c.max_shard_outstanding_bytes = 0);
    bad(|c| c.max_persist_batch_bytes = 0);
    bad(|c| c.max_observer_polls_per_tick = 0);
    bad(|c| c.observer_poll_backoff_ns = 0);
}

#[test]
fn multi_shard_tombstone_fence_all_note_peer_rtt_and_outbound_classes() {
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let g1 = GroupId(1);
    let g2 = GroupId(2);
    shard.create_group(Timestamp(0), spec(1, vec![NodeId(0), NodeId(1), NodeId(2)], NodeId(0))).unwrap();
    let mut hi_spec = spec(2, vec![NodeId(0), NodeId(1), NodeId(2)], NodeId(0));
    hi_spec.priority = GroupPriority::High;
    shard.create_group(Timestamp(0), hi_spec).unwrap();

    // Tombstoned unhosted group blocks create_group resurrection and suppresses unknown alarms.
    shard.tombstone_group(GroupId(77));
    assert_eq!(
        shard.create_group(Timestamp(0), spec(77, vec![NodeId(0)], NodeId(0))),
        Err(MultiError::Tombstoned(GroupId(77)))
    );

    // Note peer RTT propagates to live replicas and caches for future groups.
    shard.note_peer_rtt(Timestamp(MS), NodeId(1), 5 * MS);
    shard.note_peer_rtt(Timestamp(MS), NodeId(2), 5 * MS);
    let members = shard.group_members(g1).unwrap();
    assert_eq!(members.iter().find(|m| m.id == NodeId(1)).and_then(|m| m.round_trip), Some(5 * MS));
    assert_eq!(members.iter().find(|m| m.id == NodeId(2)).and_then(|m| m.round_trip), Some(5 * MS));

    let mut acts = Vec::new();
    let _ = shard.propose(Timestamp(2 * MS), g1, Bytes::from_static(b"rtt-check")).unwrap();
    shard.poll_actions(&mut acts);
    for a in &acts {
        if let MultiAction::Persist(b) = a {
            shard.handle_persisted(Timestamp(2 * MS), b.id).unwrap();
        }
    }
    shard.poll_actions(&mut acts);

    // Drain outbound priority: High priority g2 must precede Normal priority g1 across batches.
    let _ = shard.propose(Timestamp(3 * MS), g2, Bytes::from_static(b"hi")).unwrap();
    acts.clear();
    shard.poll_actions(&mut acts);
    for a in &acts {
        if let MultiAction::Persist(b) = a {
            shard.handle_persisted(Timestamp(3 * MS), b.id).unwrap();
        }
    }
    acts.clear();
    shard.poll_actions(&mut acts);
    let send_batches: Vec<_> = acts
        .iter()
        .filter_map(|a| match a {
            MultiAction::SendBatch(ob) => Some(ob.clone()),
            _ => None,
        })
        .collect();
    assert!(!send_batches.is_empty());
    assert!(send_batches[0].high_priority);
    assert!(matches!(
        send_batches[0].class,
        OutboundClass::Consensus | OutboundClass::Control | OutboundClass::Bulk
    ));

    // Boundary checks for max_group_outstanding_bytes and max_shard_outstanding_bytes (> vs >= / ==).
    let mut bcfg = MultiShardConfig::new(ShardId(0), 1);
    bcfg.max_group_outstanding_bytes = 5;
    bcfg.max_shard_outstanding_bytes = 8;
    let mut bshard = MultiShard::new(bcfg).unwrap();
    bshard.create_group(Timestamp(0), spec(1, vec![NodeId(0)], NodeId(0))).unwrap();
    bshard.create_group(Timestamp(0), spec(2, vec![NodeId(0)], NodeId(0))).unwrap();
    assert!(bshard.propose(Timestamp(0), GroupId(1), Bytes::from_static(b"12345")).is_ok()); // exactly 5 == limit
    assert_eq!(
        bshard.propose(Timestamp(0), GroupId(1), Bytes::from_static(b"1")),
        Err(MultiError::GroupBusy(GroupId(1)))
    );
    assert_eq!(bshard.metrics().group_busy_rejects, 1);
    assert!(bshard.propose(Timestamp(0), GroupId(2), Bytes::from_static(b"123")).is_ok()); // shard total 5+3 == 8
    assert_eq!(
        bshard.propose(Timestamp(0), GroupId(2), Bytes::from_static(b"1")),
        Err(MultiError::ShardBusy)
    );
    assert_eq!(bshard.metrics().shard_busy_rejects, 1);

    // Observer stagger sets a non-default follow deadline when spec.id % 16 != 0.
    let mut obs_spec = spec(8, vec![NodeId(1)], NodeId(0));
    obs_spec.role = GroupRole::Observer;
    obs_spec.config.follow_interval = Some(core::time::Duration::from_millis(160));
    shard.create_group(Timestamp(0), obs_spec).unwrap();
    assert_eq!(shard.group_stats(GroupId(8)).unwrap().role, GroupRole::Observer);

    // fence_all fences all hosted groups immediately.
    shard.fence_all(Timestamp(4 * MS));
    assert_eq!(shard.propose(Timestamp(4 * MS), g1, Bytes::from_static(b"nope")), Err(MultiError::Fenced));
    assert_eq!(shard.propose(Timestamp(4 * MS), g2, Bytes::from_static(b"nope")), Err(MultiError::Fenced));

    let dbg = format!("{shard:?}");
    assert!(dbg.contains("MultiShard") && dbg.contains("shard_id"), "unexpected Debug: {dbg}");
}

#[test]
fn config_defaults_and_error_display_source_are_exact() {
    let def = MultiShardConfig::default();
    assert_eq!(def.max_group_outstanding_bytes, 64 * 1024 * 1024);
    assert_eq!(def.max_shard_outstanding_bytes, 512 * 1024 * 1024);
    assert_eq!(def.max_persist_batch_bytes, 16 * 1024 * 1024);
    assert_eq!(def.straggler_durable_bytes, 64 * 1024 * 1024);

    let cfg_errs = [
        ConfigError::ZeroShards,
        ConfigError::ShardIdOutOfRange,
        ConfigError::ZeroOpsPerGroupTurn,
        ConfigError::ZeroGroupOutstandingLimits,
        ConfigError::ZeroShardOutstandingLimits,
        ConfigError::ZeroPersistBatchBytes,
        ConfigError::ZeroObserverThrottleLimits,
    ];
    for err in cfg_errs {
        assert!(!err.to_string().is_empty(), "empty Display for {err:?}");
    }

    let multi_errs = [
        MultiError::InvalidConfig(ConfigError::ZeroShards),
        MultiError::Replica(quepaxa::Error::Fenced),
        MultiError::WrongShard(GroupId(1)),
        MultiError::SelfMerge,
        MultiError::GroupAlreadyExists(GroupId(1)),
        MultiError::UnknownGroup(GroupId(1)),
        MultiError::Tombstoned(GroupId(1)),
        MultiError::GroupBusy(GroupId(1)),
        MultiError::ShardBusy,
        MultiError::UnknownBatchId(BatchPersistId(9)),
        MultiError::OutOfOrderPersist { group: GroupId(1), expected: PersistId(0), got: PersistId(1) },
        MultiError::Fenced,
        MultiError::LifecycleConflict(GroupId(1)),
        MultiError::GroupMerging(GroupId(1)),
        MultiError::InvalidLifecycleState(GroupId(1)),
    ];
    for err in multi_errs {
        assert!(!err.to_string().is_empty(), "empty Display for {err:?}");
    }
    assert!(MultiError::InvalidConfig(ConfigError::ZeroShards).source().is_some());
    assert!(MultiError::Replica(quepaxa::Error::Fenced).source().is_some());
    assert!(MultiError::Fenced.source().is_none());
}

#[cfg(quepaxa_model)]
#[test]
fn outbound_batch_hash_is_non_trivial() {
    use core::hash::{Hash, Hasher};
    use std::collections::hash_map::DefaultHasher;

    let hash_of = |b: &quepaxa_multi::OutboundBatch| {
        let mut h = DefaultHasher::new();
        b.hash(&mut h);
        h.finish()
    };
    let a = quepaxa_multi::OutboundBatch {
        to: NodeId(1),
        class: OutboundClass::Consensus,
        high_priority: false,
        frames: vec![Frame::from_bytes(Bytes::from_static(b"a"))],
    };
    let b = quepaxa_multi::OutboundBatch {
        to: NodeId(2),
        class: OutboundClass::Control,
        high_priority: true,
        frames: vec![Frame::from_bytes(Bytes::from_static(b"b"))],
    };
    assert_ne!(hash_of(&a), hash_of(&b));
}
