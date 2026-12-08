# Online split, merge, and tombstones

`quepaxa-multi` coordinates online shard splits (`FR-M11`), three-phase merge drains (`FR-M12`),
and permanent tombstones (`FR-M1`) on [`MultiShard`](crate::MultiShard) without putting application
key-range metadata in the consensus log engine.

## Online split lifecycle

1. **Propose split barrier.** Call [`MultiShard::begin_split`](crate::MultiShard::begin_split) on
   `parent` with a `child` [`GroupId`](crate::GroupId) and opaque `command` bytes. `parent` moves
   to [`SplitState::Proposed`](crate::SplitState::Proposed) and rejects concurrent split or merge
   operations with [`MultiError::LifecycleConflict`](crate::MultiError::LifecycleConflict).
2. **Wait for apply-site readiness.** When `command` commits, `MultiShard` moves `parent` to
   [`SplitState::Ready`](crate::SplitState::Ready) and emits
   [`MultiAction::SplitReady`](crate::MultiAction::SplitReady) with `split_slot` and `core_state`
   (`Some` iff `parent.emitted_index() == split_slot + 1`). If the barrier drops or the group
   fences, `MultiShard` emits [`MultiAction::SplitAborted`](crate::MultiAction::SplitAborted).
3. **Create child group.** After applying all slots through `split_slot`, call
   [`MultiShard::complete_split`](crate::MultiShard::complete_split) with either:
   - [`SplitInit::Fresh`](crate::SplitInit::Fresh) (recommended): starts a child log at `Slot(0)`
     seeded from the application snapshot at `split_slot`.
   - [`SplitInit::FromCoreState`](crate::SplitInit::FromCoreState): initializes the child at
     `through + 1` from the parent `core_state` at `split_slot`.

   Followers that did not call `begin_split` call `complete_split` with `parent: None` (or
   `Some(parent)` when `parent` has `split == None`) when they apply the committed split entry in
   [`MultiAction::Commit`](crate::MultiAction::Commit). For cross-shard splits where `child` hashes
   to a different shard, extract a typed [`SplitMarker`](crate::SplitMarker) on the parent shard
   via [`MultiShard::take_split_marker`](crate::MultiShard::take_split_marker) and pass it to
   [`MultiShard::complete_split_with_marker`](crate::MultiShard::complete_split_with_marker) on
   the child shard instead of calling `cancel_split`.
   [`MultiShard::cancel_split`](crate::MultiShard::cancel_split) only clears `None` or
   [`SplitState::Ready`](crate::SplitState::Ready) and rejects in-flight
   [`SplitState::Proposed`](crate::SplitState::Proposed) splits with
   [`MultiError::InvalidLifecycleState`](crate::MultiError::InvalidLifecycleState).

Call [`balanced_leader_order`](crate::balanced_leader_order) when building `child_spec.config` so
initial preferred leaders rotate across nodes by `group.0 % members.len()`.

## Three-phase merge drain lifecycle

1. **Reject new proposals (`DrainingProposals`).** Call
   [`MultiShard::begin_merge_drain`](crate::MultiShard::begin_merge_drain) with distinct `source`
   and `target` groups (validating that `target` is not tombstoned and, when co-located on the
   same shard, exists and is neither fenced nor merging). Because `quepaxa-multi` has no key
   ranges, `begin_merge_drain` enforces a whole-group freeze barrier: `source` immediately rejects
   all new proposals with [`MultiError::GroupMerging`](crate::MultiError::GroupMerging).
2. **Wait for read barrier (`DrainingBarrier`).** Once pre-existing in-flight proposals settle,
   `MultiShard` submits a linearizable `read_barrier` on `source`. When it resolves, `source`
   enters [`MergeState::DrainReady`](crate::MergeState::DrainReady) and emits
   [`MultiAction::MergeDrainReady`](crate::MultiAction::MergeDrainReady). If the barrier drops or
   storage fails, `MultiShard` emits [`MultiAction::MergeAborted`](crate::MultiAction::MergeAborted).
   [`MultiShard::cancel_merge`](crate::MultiShard::cancel_merge) clears the drain and restores
   proposals.
3. **Retire and tombstone (`complete_merge_remove`).** After copying `source` state through
   `barrier_slot` into `target`, call
   [`MultiShard::complete_merge_remove`](crate::MultiShard::complete_merge_remove). It removes
   `source` and permanently tombstones both `GroupId` and `wire_cluster_id` in
   [`Router`](crate::Router), blocking zombie resurrection with
   [`MultiError::Tombstoned`](crate::MultiError::Tombstoned) and dropping late packets. After a
   restart, call [`MultiShard::tombstone_group`](crate::MultiShard::tombstone_group) for any
   previously merged or removed groups absent from durable state.

## Complete example

```
use bytes::Bytes;
use quepaxa::{Config, NodeId, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId,
    SplitInit, balanced_leader_order,
};

let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1))?;
let parent = GroupId(10);
let child = GroupId(11);
let target = GroupId(12);

let members = [NodeId(0)];
for gid in [parent, target] {
    let mut cfg = Config::new(gid.to_cluster_id(), NodeId(0), members.to_vec(), [gid.0 as u8; 32]);
    cfg.leader_order = balanced_leader_order(gid, &members);
    shard.create_group(Timestamp(0), GroupSpec::new(gid, cfg))?;
}

let drain = |s: &mut MultiShard, ts: u64| -> Result<Vec<MultiAction>, MultiError> {
    let mut all = Vec::new();
    let mut buf = Vec::new();
    loop {
        buf.clear();
        s.poll_actions(&mut buf);
        if buf.is_empty() {
            break;
        }
        let mut persist_ids = Vec::new();
        for a in buf.drain(..) {
            if let MultiAction::Persist(ref pb) = a {
                persist_ids.push(pb.id);
            }
            all.push(a);
        }
        for pid in persist_ids {
            s.handle_persisted(Timestamp(ts), pid)?;
        }
    }
    Ok(all)
};
drain(&mut shard, 1)?;

shard.begin_split(Timestamp(2), parent, child, Bytes::from_static(b"split-at-m"))?;
let split_actions = drain(&mut shard, 3)?;
let (split_slot, core_state) = split_actions
    .into_iter()
    .find_map(|a| match a {
        MultiAction::SplitReady { parent: p, child: c, split_slot, core_state }
            if p == parent && c == child =>
        {
            Some((split_slot, core_state))
        }
        _ => None,
    })
    .ok_or(MultiError::InvalidLifecycleState(parent))?;

let child_cfg = Config::new(child.to_cluster_id(), NodeId(0), members.to_vec(), [11; 32]);
shard.complete_split(
    Timestamp(4),
    Some(parent),
    GroupSpec::new(child, child_cfg.clone()),
    SplitInit::FromCoreState {
        through: split_slot,
        core_state: core_state.ok_or(MultiError::InvalidLifecycleState(parent))?,
    },
)?;
drain(&mut shard, 5)?;
assert!(shard.contains_group(child));

shard.propose(Timestamp(6), child, Bytes::from_static(b"in-flight"))?;
shard.begin_merge_drain(Timestamp(7), child, target)?;
assert_eq!(
    shard.propose(Timestamp(8), child, Bytes::from_static(b"after-drain")),
    Err(MultiError::GroupMerging(child))
);
let merge_actions = drain(&mut shard, 9)?;
assert!(merge_actions.iter().any(|a| matches!(
    a,
    MultiAction::MergeDrainReady { source, target: t, .. } if *source == child && *t == target
)));
shard.complete_merge_remove(child)?;
assert!(!shard.contains_group(child));
assert_eq!(
    shard.create_group(Timestamp(10), GroupSpec::new(child, child_cfg)),
    Err(MultiError::Tombstoned(child))
);
# Ok::<(), quepaxa_multi::MultiError>(())
```
