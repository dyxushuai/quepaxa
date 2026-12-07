# Snapshots, budgets, and window allocation

Groups on one shard share disk bandwidth, network links, and memory. `quepaxa-multi` coordinates
snapshot concurrency, straggler compaction, and per-group `in_flight_slots` windows while keeping
the safety core free of clocks and locks.

## Leak-free `SnapshotBudget` permit handling

[`SnapshotBudget`](crate::SnapshotBudget) bounds concurrent snapshot transfers by
`max_concurrent` active permits and `max_inflight_bytes` aggregate reserved bytes.

- [`SnapshotBudget::request`](crate::SnapshotBudget::request) grants a
  [`SnapshotPermit`](crate::SnapshotPermit) immediately only when no waiter is queued ahead and
  both `active_count() < max_concurrent` and `active_count() == 0 || inflight_bytes +
  estimated_bytes <= max_inflight_bytes`.
- **Oversized cold start.** When `active_count() == 0`, one request with
  `estimated_bytes > max_inflight_bytes` is admitted so large groups can make progress.
- **Strict FIFO ordering.** Once a waiter is queued, later smaller requests wait behind it so large
  snapshots do not starve.
- **Leak-free release.** Return every granted `SnapshotPermit` via
  [`SnapshotBudget::release`](crate::SnapshotBudget::release) on completion, error, or
  cancellation. `release(permit.id)` subtracts `reserved_bytes` and returns all newly admitted
  waiters in FIFO order. Call
  [`SnapshotBudget::cancel_group_waiters`](crate::SnapshotBudget::cancel_group_waiters) when a
  group is removed or fenced while it has queued waiters.

## Straggler compaction

When a group's retained slots or durable bytes since compaction reach
[`MultiShardConfig::straggler_retained_slots`](crate::MultiShardConfig::straggler_retained_slots)
or [`straggler_durable_bytes`](crate::MultiShardConfig::straggler_durable_bytes) past
`straggler_cooldown_ns`, [`MultiShard::poll_actions`](crate::MultiShard::poll_actions) emits
[`MultiAction::RecommendCompact`](crate::MultiAction::RecommendCompact):

1. Read `(through, core_state)` at the emitted cut with
   [`MultiShard::group_core_state`](crate::MultiShard::group_core_state).
2. Persist the application snapshot and `core_state` durably.
3. Call [`MultiShard::compact_group`](crate::MultiShard::compact_group), or
   [`MultiShard::install_snapshot`](crate::MultiShard::install_snapshot) when catching up from
   [`MultiAction::SnapshotNeeded`](crate::MultiAction::SnapshotNeeded). If persisting an installed
   snapshot fails on disk, call [`MultiShard::fence_group`](crate::MultiShard::fence_group) to
   fence only that group.

## Window rebalancing and shared RTT cache

[`MultiShard::note_peer_rtt`](crate::MultiShard::note_peer_rtt) stores the latest physical RTT per
peer in [`RttCache`](crate::RttCache), ignores stale timestamps, and updates every live non-fenced
replica. Calling
[`MultiShard::rebalance_in_flight_slots`](crate::MultiShard::rebalance_in_flight_slots) resets idle
groups to `1` and distributes `total_budget` across active groups via
[`WindowCoordinator::allocate`](crate::WindowCoordinator::allocate) in proportion to backlog
weights, clamped to `[1, max_slots.max(1)]`.

## Example

```
use quepaxa::{NodeId, Slot};
use quepaxa_multi::{
    GroupId, SnapshotBudget, SnapshotBudgetConfig, SnapshotRequest, WindowCoordinator,
};

let mut budget = SnapshotBudget::new(SnapshotBudgetConfig {
    max_concurrent: 2,
    max_inflight_bytes: 100,
});

let p0 = budget
    .request(SnapshotRequest {
        group: GroupId(1),
        peer: NodeId(1),
        through: Slot(10),
        estimated_bytes: 60,
    })
    .expect("first permit");
let p1 = budget
    .request(SnapshotRequest {
        group: GroupId(2),
        peer: NodeId(2),
        through: Slot(12),
        estimated_bytes: 40,
    })
    .expect("second permit");
assert!(budget
    .request(SnapshotRequest {
        group: GroupId(3),
        peer: NodeId(1),
        through: Slot(15),
        estimated_bytes: 80,
    })
    .is_none());
assert!(budget
    .request(SnapshotRequest {
        group: GroupId(4),
        peer: NodeId(1),
        through: Slot(16),
        estimated_bytes: 10,
    })
    .is_none());

budget.cancel_group_waiters(GroupId(4));
assert!(budget.release(p0.id).is_empty());
let woken = budget.release(p1.id);
assert_eq!(woken.len(), 1);
assert_eq!(woken[0].group, GroupId(3));

assert!(budget.release(woken[0].id).is_empty());
assert_eq!((budget.active_count(), budget.inflight_bytes(), budget.queued_len()), (0, 0, 0));

let (allocs, saturated) =
    WindowCoordinator::allocate(&[(GroupId(1), 50, 4), (GroupId(2), 10, 8)], 6);
assert!(!saturated);
assert_eq!(allocs.iter().map(|&(_, w)| w).sum::<u32>(), 6);
assert!(allocs.iter().all(|&(_, w)| w >= 1));
```
