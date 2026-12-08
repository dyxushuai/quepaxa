# Driving a MultiShard

A [`MultiShard`](crate::MultiShard) is a single-owner, lock-free coordinator over co-located
[`quepaxa::Replica`](quepaxa::Replica) instances. Drive each shard from one thread or task: feed
events in, drain [`MultiShard::poll_actions`](crate::MultiShard::poll_actions), carry out
persistence and network batches, and re-arm one timer for
[`MultiShard::next_deadline`](crate::MultiShard::next_deadline).

## Single-owner loop

1. **Deliver inputs.** Call [`MultiShard::propose`](crate::MultiShard::propose),
   [`propose_batch`](crate::MultiShard::propose_batch),
   [`read_barrier`](crate::MultiShard::read_barrier),
   [`read_barrier_batch`](crate::MultiShard::read_barrier_batch),
   [`propose_reconfiguration`](crate::MultiShard::propose_reconfiguration), or
   [`propose_leader_order`](crate::MultiShard::propose_leader_order) for client requests. Call
   [`MultiShard::handle_message`](crate::MultiShard::handle_message) for network packets,
   [`MultiShard::handle_persisted`](crate::MultiShard::handle_persisted) or
   [`MultiShard::handle_storage_failed`](crate::MultiShard::handle_storage_failed) for storage
   completions, and [`MultiShard::handle_timeout`](crate::MultiShard::handle_timeout) when `now`
   reaches `next_deadline`.
2. **Drain actions.** Call [`MultiShard::poll_actions`](crate::MultiShard::poll_actions) into a
   reusable buffer. `MultiShard` drains every replica internally after each call, so
   [`quepaxa::Error::NotDrained`] cannot occur.
3. **Execute actions in order.**
   - [`MultiAction::Persist`](crate::MultiAction::Persist) comes first.
   - [`MultiAction::SendBatch`](crate::MultiAction::SendBatch) drains
     [`GroupPriority::High`](crate::GroupPriority::High) ahead of
     [`GroupPriority::Normal`](crate::GroupPriority::Normal), ordered by destination peer and
     [`quepaxa::OutboundClass`](quepaxa::OutboundClass).
   - [`MultiAction::UnknownGroupMessage`](crate::MultiAction::UnknownGroupMessage) reports packets
     addressed to non-tombstone unknown `cluster_id` values.
   - Per-group actions ([`Commit`](crate::MultiAction::Commit),
     [`Committed`](crate::MultiAction::Committed), [`ReadReady`](crate::MultiAction::ReadReady),
     [`SnapshotNeeded`](crate::MultiAction::SnapshotNeeded),
     [`Reconfigured`](crate::MultiAction::Reconfigured),
     [`GroupRetired`](crate::MultiAction::GroupRetired),
     [`Dropped`](crate::MultiAction::Dropped),
     [`RecommendCompact`](crate::MultiAction::RecommendCompact),
     [`SplitReady`](crate::MultiAction::SplitReady),
     [`SplitAborted`](crate::MultiAction::SplitAborted),
     [`MergeDrainReady`](crate::MultiAction::MergeDrainReady), and
     [`MergeAborted`](crate::MultiAction::MergeAborted)) drain round-robin, bounded by
     [`MultiShardConfig::max_ops_per_group_turn`](crate::MultiShardConfig::max_ops_per_group_turn).
4. **Re-arm one timer.** [`MultiShard::next_deadline`](crate::MultiShard::next_deadline) returns the
   earliest deadline across active groups in `O(1)`. When
   [`MultiShard::is_idle`](crate::MultiShard::is_idle) is `true`, `next_deadline()` is guaranteed to
   be `None` (zero-heartbeat quiescence).

## `cluster_id[0..8]` GroupId encoding and routing

Every group has a [`GroupId`](crate::GroupId) whose canonical 16-byte cluster id is built by
[`GroupId::to_cluster_id`](crate::GroupId::to_cluster_id):

- Bytes `[0..8]` hold `group.0.to_le_bytes()`.
- Bytes `[8..16]` hold the fixed tag `b"QMG\x01\0\0\0\0"`.

When [`quepaxa::Config`](quepaxa::Config) sets a custom `leader_order`, `quepaxa` mixes a hash of
`leader_order` only into `cluster_id[8..16]`. Bytes `[0..8]` stay unchanged. Because
[`shard_for`](crate::shard_for) hashes only `cluster_id[0..8]`, every replica of a group maps to
the same shard across `leader_order` rotations. Both
[`MultiShard::create_group`](crate::MultiShard::create_group) and
[`recover_group`](crate::MultiShard::recover_group) verify
`spec.config.cluster_id[0..8] == spec.id.0.to_le_bytes()` and return
[`MultiError::ClusterIdMismatch`](crate::MultiError::ClusterIdMismatch) on mismatch.

## `PersistBatch`, `handle_persisted`, and `handle_storage_failed`

[`MultiAction::Persist`](crate::MultiAction::Persist) emits a [`PersistBatch`](crate::PersistBatch)
that coalesces pending writes across groups into one durability unit with a shard-unique
[`BatchPersistId`](crate::BatchPersistId):

1. Write every [`GroupPersist`](crate::GroupPersist) entry in `batch.groups` atomically (`replace`
   clears prior durable records for that `group`, otherwise append `records`) and `fsync` once.
2. Call [`MultiShard::handle_persisted`](crate::MultiShard::handle_persisted) with `batch.id` in
   strict per-group FIFO order (`PersistId(0), PersistId(1), ...`). `MultiShard` checks every
   live, unfenced entry against that group's next expected `PersistId` (Scheme A): if any entry
   arrives out of order, `handle_persisted` returns
   [`MultiError::OutOfOrderPersist`](crate::MultiError::OutOfOrderPersist) without consuming
   `batch.id`, without submitting `Input::Persisted`, and without releasing `then` sends. Groups
   removed or fenced while the batch was in flight are skipped cleanly, and any per-group
   `Replica` error is returned after processing all remaining groups in the batch.
3. On I/O failure, call
   [`MultiShard::handle_storage_failed`](crate::MultiShard::handle_storage_failed) with `batch.id`.
   `MultiShard` permanently fences every live group in that batch (rejecting future proposals with
   [`MultiError::Fenced`](crate::MultiError::Fenced)) and aborts any active split or merge on
   those groups, while unaffected groups keep running. Call
   [`MultiShard::fence_group`](crate::MultiShard::fence_group) to fence a single group (for
   example on snapshot write failure) or [`MultiShard::fence_all`](crate::MultiShard::fence_all)
   to fence the entire shard.

## Handling `UnknownGroupMessage`

When [`MultiShard::handle_message`](crate::MultiShard::handle_message) receives a packet with a
valid Wire v5 header whose `cluster_id` is neither active nor tombstoned, it stages
[`MultiAction::UnknownGroupMessage`](crate::MultiAction::UnknownGroupMessage) with the zero-copy
[`quepaxa::PacketHeader`](quepaxa::PacketHeader) and packet bytes. Inspect `header.cluster_id[0..8]`
to create or recover the group lazily, forward the packet if it arrived at the wrong shard, or call
[`MultiShard::tombstone_group`](crate::MultiShard::tombstone_group) if the group was retired so
future packets drop silently.

## Complete example

```
use bytes::Bytes;
use quepaxa::{Config, Frame, NodeId, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiAction, MultiError, MultiShard, MultiShardConfig, ShardId,
    shard_for, shard_for_group,
};
use std::collections::BTreeMap;

let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1))?;

let g1 = GroupId(1);
let mut cfg1 = Config::new(g1.to_cluster_id(), NodeId(0), vec![NodeId(0)], [1; 32]);
cfg1.leader_order = vec![NodeId(0)];
assert_eq!(shard_for(cfg1.cluster_id, 4), shard_for_group(g1, 4));

shard.create_group(Timestamp(0), GroupSpec::new(g1, cfg1))?;
let p1 = shard.propose(Timestamp(1), g1, Bytes::from_static(b"put k v"))?;

let mut disk: BTreeMap<GroupId, Vec<Bytes>> = BTreeMap::new();
let mut committed = Vec::new();
let mut actions = Vec::new();
loop {
    actions.clear();
    shard.poll_actions(&mut actions);
    if actions.is_empty() {
        break;
    }
    for action in actions.drain(..) {
        match action {
            MultiAction::Persist(batch) => {
                for gp in batch.groups {
                    let log = disk.entry(gp.group).or_default();
                    if gp.replace {
                        log.clear();
                    }
                    log.extend(gp.records.into_iter().map(Frame::into_bytes));
                }
                shard.handle_persisted(Timestamp(2), batch.id)?;
            }
            MultiAction::Commit { group, entries, .. } => {
                committed.extend(entries.into_iter().map(|e| (group, e.payload)));
            }
            MultiAction::Committed { group, id, .. } => assert_eq!((group, id), (g1, p1)),
            _ => {}
        }
    }
}
assert_eq!(committed, [(g1, Bytes::from_static(b"put k v"))]);
assert!(shard.is_idle());
assert_eq!(shard.next_deadline(), None);

let mut peer = quepaxa::Replica::bootstrap(
    Config::new(GroupId(99).to_cluster_id(), NodeId(1), vec![NodeId(0), NodeId(1)], [9; 32]),
    Timestamp(0),
)?;
let mut r_actions = Vec::new();
peer.poll_actions(&mut r_actions);
let first = r_actions.drain(..).next();
if let Some(quepaxa::Action::Persist { id, .. }) = first {
    peer.handle(Timestamp(0), quepaxa::Input::Persisted(id))?;
    peer.poll_actions(&mut r_actions);
}
peer.propose(Timestamp(3), Bytes::from_static(b"who"))?;
peer.poll_actions(&mut r_actions);
let pkt = r_actions
    .into_iter()
    .find_map(|a| match a {
        quepaxa::Action::Send(out) => Some(out.frame.into_bytes()),
        _ => None,
    })
    .ok_or(MultiError::InvalidConfig("expected outbound packet"))?;

shard.handle_message(Timestamp(4), pkt)?;
actions.clear();
shard.poll_actions(&mut actions);
assert!(matches!(actions.as_slice(), [MultiAction::UnknownGroupMessage { .. }]));

let g2 = GroupId(2);
shard.create_group(
    Timestamp(5),
    GroupSpec::new(g2, Config::new(g2.to_cluster_id(), NodeId(0), vec![NodeId(0)], [2; 32])),
)?;
actions.clear();
shard.poll_actions(&mut actions);
let batch_id = match actions.first() {
    Some(MultiAction::Persist(batch)) => batch.id,
    _ => return Err(MultiError::InvalidConfig("expected persist batch")),
};
shard.handle_storage_failed(Timestamp(6), batch_id)?;
assert_eq!(shard.propose(Timestamp(7), g2, Bytes::from_static(b"x")), Err(MultiError::Fenced));
assert!(shard.propose(Timestamp(7), g1, Bytes::from_static(b"ok")).is_ok());
# Ok::<(), quepaxa_multi::MultiError>(())
```
