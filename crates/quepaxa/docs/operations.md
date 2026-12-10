# Operating a cluster

This chapter covers running [`Replica`](crate::Replica) clusters in production: how QuePaxa's
operational concepts differ from Raft, how to tune LAN and wide-area timers and pipelining,
how to manage membership, observers and snapshots, and what to watch in
[`Metrics`](crate::Metrics) and [`MemberView`](crate::MemberView). Read
[`driving`](crate::guide::driving) first for the host event-loop contract, and
[`tuning`](crate::guide::tuning) for the full field reference on [`Config`](crate::Config).

## Terminology: QuePaxa vs. Raft

Operators coming from Raft-family systems often expect elections, terms and exclusive
leaders. QuePaxa separates **performance hints** (who leads the fast path) from **safety
and liveness** (any replica can drive any slot without a timeout):

| QuePaxa term | Closest Raft analog | How QuePaxa differs in operation |
|---|---|---|
| **Preferred proposer** (leader) | Leader | Index `0` of the active leader order; holds the reserved top priority in round 1 phase 0 for a 1-RTT fast path. Not an exclusive writer: if it is slow or down, other replicas decide slots directly with randomized priorities and no election. |
| **Deputy** | Candidate / next leader | Index `1` (or the next unsuspected member) of the leader order. When a follower suspects the target of silence (`σ`), it forwards pending entries to the deputy so one proposer drives them instead of all followers contending before rotation. |
| **Hedging** | Election timeout | Entries forwarded to the target that stay uncommitted past the adaptive hedge delay `δ` are proposed directly by the follower (or after `4·δ`, capped at `hedge_max`, when the target keeps acknowledging forwards and deciding slots; bounded at `4·hedge_max`). Affects only latency, never safety. |
| **Step-aside** | Leader step-down on slow disk | When the target's own disk stalls (`4·δ`, capped at `hedge_max`, while other replicas continue deciding), it stops acknowledging forwards and hands entries to the next member until its disk catches up. Suppressed during a shared stall when no replica decides. |
| **Epoch** | Term (`epoch` only tracks membership/order) | A range of slots sharing one member list and leader order (`Epoch 0` is the initial config). Only membership or leader-order changes create a new epoch (at slot `s + 64`); missed-slot rotations and step-asides do not bump an epoch or run elections. |
| **Observer** | Learner | A non-voting replica outside `members` with `Config::follow_interval > 0`. Pulls decided slots via `CatchUp`, holds no recorder registers, never emits [`Action::Retired`](crate::Action::Retired), and serves [`Replica::read_barrier`](crate::Replica::read_barrier) directly against a voting majority. |

## LAN and WAN timer and pipeline tuning

[`Config::new`](crate::Config::new) ships defaults for a low-latency LAN. Across regions,
adjust timers and pipeline bounds so initial requests are not resent prematurely and followers
do not hedge around a healthy preferred proposer:

| Setting | LAN default | Wide-area starting point (~150 ms RTT) | Operational effect |
|---|---|---|---|
| `retransmit_interval` | `50 ms` | `250–400 ms` (above max RTT to a majority) | Floor for consensus resends (doubles per resend up to `hedge_max`) and retry period for catch-up, reads and content fetches. |
| `hedge_min` | `20 ms` | `20–50 ms` | Lower bound on adaptive hedge delay `δ`. |
| `hedge_max` | `1 s` | `3 s` (above worst healthy leader commit path) | Upper bound on `δ` (`hedge_max / 4` is used before the first commit sample) and cap on backoff and suspicion checks. |
| `max_in_flight_slots` | `8` | `16–32` (max `64`) | Upper bound on concurrent slots driven and default sizing factor for `content_cache_bytes`. |
| `tune_in_flight_slots` | `false` | `true` | Adapts active `in_flight_slots` online across `1..=max_in_flight_slots` while leading using batch saturation, demand and follower lag. |
| `follow_interval` | `0` (off) | `0` (members), `retransmit_interval` (observers) | Background `CatchUp` polling interval while outside the latest epoch; stops automatically once the replica becomes a member. |

Timers and concurrency limits never affect safety ([`tuning`](crate::guide::tuning)). For
cross-region clusters with traffic from multiple regions, also consider enabling
[`Config::placement`](crate::Config::placement) on every member so the preferred proposer
automatically moves to the replica with the lowest weighted commit latency, and leave
[`Config::inline_batch_bytes`](crate::Config::inline_batch_bytes) at `1024` unless direct
`Data` broadcasts routinely arrive after `RecordRequest`s (`fetches` / `parked_requests`).

### Multi-group quiescence and shared peer RTT

- **Native quiescence ([`Replica::is_idle`](crate::Replica::is_idle)):** Returns `true` when
  a live replica has no pending work, undrained actions, in-flight durability writes, active
  timers, or unemitted commits. Whenever `is_idle()` is `true`,
  [`Replica::next_deadline`](crate::Replica::next_deadline) is guaranteed to be `None`, so
  multi-group hosts can park idle replicas with zero timer wakeups until the next request or
  [`Input`](crate::Input) arrives.
- **Shared peer RTT ([`Replica::note_peer_rtt`](crate::Replica::note_peer_rtt) and
  [`RttSource::Injected`](crate::RttSource::Injected)):** Multi-group hosts that probe
  each physical peer once per node rather than per group can set `rtt_source = RttSource::Injected` on [`PlacementConfig`](crate::PlacementConfig) to
  suppress per-group `RttProbe` messages while injecting measured samples via
  `note_peer_rtt`, keeping local `self -> peer` RTTs in [`Replica::members`](crate::Replica::members)
  and cold `request_rtt` seeding active without touching consensus safety paths.

```rust
use core::time::Duration;
use quepaxa::{Config, NodeId, Replica, Timestamp};

let members = vec![NodeId(0), NodeId(1), NodeId(2)];
let mut cfg = Config::new(*b"prod-wan-0000001", NodeId(0), members.clone(), [11; 32]);
// Put the replica with the lowest RTT to a majority first.
cfg.leader_order = vec![NodeId(1), NodeId(0), NodeId(2)];
// ~150 ms cross-region links: set retransmit_interval above majority RTT,
// and hedge_max above the slowest healthy commit path through the leader.
cfg.retransmit_interval = Duration::from_millis(400);
cfg.hedge_min = Duration::from_millis(30);
cfg.hedge_max = Duration::from_secs(3);
cfg.max_in_flight_slots = 32;
cfg.tune_in_flight_slots = true;

let mut replica = Replica::bootstrap(cfg, Timestamp(0))?;
// Online tuning starts active concurrency at 1 when `tune_in_flight_slots` is enabled.
assert_eq!(replica.in_flight_slots(), 1);
// Operators can also adjust the active window manually within `1..=max_in_flight_slots`.
replica.set_in_flight_slots(8)?;
assert_eq!(replica.in_flight_slots(), 8);

// Non-voting regional observer: same initial `members`, own id outside it, polling enabled.
let mut observer_cfg = Config::new(*b"prod-wan-0000001", NodeId(10), members, [12; 32]);
observer_cfg.leader_order = vec![NodeId(1), NodeId(0), NodeId(2)];
observer_cfg.retransmit_interval = Duration::from_millis(400);
observer_cfg.hedge_max = Duration::from_secs(3);
observer_cfg.follow_interval = Some(observer_cfg.retransmit_interval);

let observer = Replica::bootstrap(observer_cfg, Timestamp(0))?;
assert!(!observer.is_member());
# Ok::<(), quepaxa::Error>(())
```

## Membership, observers, and snapshots

### Adding, replacing, and retiring members

1. **Pre-warm the joining replica.** Start it with the cluster's initial `Config` (its own
   `NodeId` outside `members`) and `follow_interval: Some(...)` so it catches up before voting.
2. **Propose the change.** Call
   [`Replica::propose_reconfiguration`](crate::Replica::propose_reconfiguration) with the full
   new `members` list and `leader_order`. If decided in slot `s`, it takes effect at `s + 64`,
   when every replica emits [`Action::Reconfigured`](crate::Action::Reconfigured). Only one
   change may be in flight at a time ([`Error::ReconfigurationPending`](crate::Error::ReconfigurationPending));
   concurrent changes that lose the race report [`Action::Dropped`](crate::Action::Dropped) with
   [`DropReason::Superseded`](crate::DropReason::Superseded).
3. **Retire removed replicas cleanly.** Keep a removed replica running until it emits
   [`Action::Retired`](crate::Action::Retired), which waits until a majority of the new epoch
   durably holds every slot before `from` and a retirement barrier commits. Replace one member
   at a time when possible ([`membership`](crate::guide::membership)).
4. **Move the preferred proposer.** Use
   [`Replica::propose_leader_order`](crate::Replica::propose_leader_order) to shift the fast-path
   leader without changing the member set.
5. **Split, merge, and recover clusters.** See
   [split, merge, and disaster recovery](crate::guide::membership#split-merge-and-disaster-recovery)
   for Pattern A (`Replica::bootstrap` at `Slot(0)`) vs. Pattern B
   ([`Replica::recover_new_cluster`](crate::Replica::recover_new_cluster)) splits and
   three-phase merge draining via [`Replica::read_barrier`](crate::Replica::read_barrier).

### Operating non-voting observers

An observer starts with the cluster's initial `Config`, an `id` not in `members`, and
`follow_interval > 0` (typically equal to `retransmit_interval`). It follows decided slots
in the background, serves [`Replica::read_barrier`](crate::Replica::read_barrier) directly
against a voting majority in 1 RTT without forwarding reads to the leader, and never votes
or emits `Action::Retired`. If a later reconfiguration adds its `id` to `members`,
[`Replica::is_member`](crate::Replica::is_member) flips to `true` and background polling stops
automatically.

### Compaction and snapshot installation

Keep `retained_slots` bounded by taking periodic snapshots off the core thread:

1. After applying slot `through = replica.emitted_index() - 1`, capture application state
   together with [`replica.core_state()`](crate::Replica::core_state) at that exact cut.
2. Persist both durably, then call
   [`Replica::compact`](crate::Replica::compact) with `Slot(through)` and `core_state`.
   The replica drops covered slots and emits a checkpoint
   [`Action::Persist`](crate::Action::Persist) with `mode: PersistMode::Replace`.
3. When a lagging or newly joined replica emits
   [`Action::SnapshotNeeded`](crate::Action::SnapshotNeeded), fetch the snapshot and
   `core_state` from `peer` and call
   [`Replica::install_snapshot`](crate::Replica::install_snapshot). Only on `Ok(true)` should
   the host replace its application state, persisting that snapshot durably **before**
   executing the queued checkpoint `Persist` ([`snapshots`](crate::guide::snapshots)).

```rust
use bytes::Bytes;
use quepaxa::{Action, Config, Frame, Input, NodeId, Outbound, Replica, Slot, Timestamp};
use std::collections::BTreeMap;

# fn drain_one(
#     r: &mut Replica,
#     disk: &mut Vec<Bytes>,
#     now: u64,
#     inbox: &mut Vec<(NodeId, Bytes)>,
#     observed: &mut Vec<(NodeId, Action)>,
# ) -> Result<bool, quepaxa::Error> {
#     let mut progressed = false;
#     let mut actions = Vec::new();
#     r.poll_actions(&mut actions);
#     while !actions.is_empty() {
#         progressed = true;
#         for action in std::mem::take(&mut actions) {
#             match action {
#                 Action::Persist { id, records, then, mode } => {
#                     if mode.is_replace() {
#                         disk.clear();
#                     }
#                     disk.extend(records.into_iter().map(Frame::into_bytes));
#                     for o in then {
#                         inbox.push((o.to, o.frame.into_bytes()));
#                     }
#                     r.handle(Timestamp(now), Input::Persisted(id))?;
#                 }
#                 Action::Send(o) => inbox.push((o.to, o.frame.into_bytes())),
#                 other => observed.push((r.id(), other)),
#             }
#         }
#         r.poll_actions(&mut actions);
#     }
#     Ok(progressed)
# }
# fn step_all(
#     replicas: &mut [Replica],
#     disks: &mut [Vec<Bytes>],
#     now: u64,
# ) -> Result<Vec<(NodeId, Action)>, quepaxa::Error> {
#     let mut observed = Vec::new();
#     let mut inbox = Vec::new();
#     loop {
#         let mut progressed = false;
#         for (r, disk) in replicas.iter_mut().zip(disks.iter_mut()) {
#             progressed |= drain_one(r, disk, now, &mut inbox, &mut observed)?;
#         }
#         for (to, bytes) in std::mem::take(&mut inbox) {
#             if let Some(pos) = replicas.iter().position(|r| r.id() == to) {
#                 progressed = true;
#                 replicas[pos].handle(Timestamp(now), Input::Message(bytes))?;
#                 drain_one(&mut replicas[pos], &mut disks[pos], now, &mut inbox, &mut observed)?;
#             }
#         }
#         if !progressed {
#             break;
#         }
#     }
#     Ok(observed)
# }
let members = vec![NodeId(0), NodeId(1), NodeId(2)];
let cfg0 = Config::new(*b"ops-cluster-0001", NodeId(0), members.clone(), [1; 32]);
let cfg1 = Config::new(*b"ops-cluster-0001", NodeId(1), members.clone(), [2; 32]);
let cfg2 = Config::new(*b"ops-cluster-0001", NodeId(2), members.clone(), [3; 32]);
let mut obs_cfg = Config::new(*b"ops-cluster-0001", NodeId(3), members, [4; 32]);
obs_cfg.follow_interval = Some(obs_cfg.retransmit_interval);
let follow_interval = obs_cfg.follow_interval.unwrap().as_nanos() as u64;

let mut replicas = vec![
    Replica::bootstrap(cfg0, Timestamp(0))?,
    Replica::bootstrap(cfg1, Timestamp(0))?,
    Replica::bootstrap(cfg2, Timestamp(0))?,
    Replica::bootstrap(obs_cfg, Timestamp(0))?,
];
let mut disks = vec![Vec::new(); 4];
let mut now = 1_000_000_u64;
let mut state0 = BTreeMap::<u64, Bytes>::new();
let _ = step_all(&mut replicas, &mut disks, now)?;

// Move preferred proposer from NodeId(0) to NodeId(1) without changing members.
let _ = replicas[0].propose_leader_order(
    Timestamp(now),
    vec![NodeId(1), NodeId(0), NodeId(2)],
)?;
let _ = step_all(&mut replicas, &mut disks, now)?;
// Drive slots past the 64-slot reconfiguration window so the new epoch takes effect.
for i in 0..70_u64 {
    now += 1_000_000;
    let _ = replicas[0].propose(Timestamp(now), Bytes::from(format!("k{i}")))?;
    for (id, action) in step_all(&mut replicas, &mut disks, now)? {
        if id == NodeId(0)
            && let Action::Commit { slot, entries } = action
            && let Some(first) = entries.into_iter().next()
        {
            state0.insert(slot.0, first.payload);
        }
    }
}
assert_eq!(replicas[0].metrics().epoch, 1);
assert_eq!(replicas[0].members()[0].id, NodeId(1));

// Observer follows via `follow_interval` polling and can serve linearizable reads.
now += follow_interval;
for r in &mut replicas {
    r.handle_timeout(Timestamp(now))?;
}
let _ = step_all(&mut replicas, &mut disks, now)?;
assert!(!replicas[3].is_member());
let read_id = replicas[3].read_barrier(Timestamp(now))?;
let observer_events = step_all(&mut replicas, &mut disks, now)?;
assert!(observer_events.iter().any(|(id, a)| *id == NodeId(3)
    && matches!(a, Action::ReadReady { id: rid, .. } if *rid == read_id)));

// Compact replica 0 up to its last emitted slot.
let through = replicas[0].emitted_index() - 1;
let core_state = replicas[0].core_state();
replicas[0].compact(Timestamp(now), Slot(through), core_state)?;
let _ = step_all(&mut replicas, &mut disks, now)?;
assert_eq!(replicas[0].metrics().retained_slots, 0);
# Ok::<(), quepaxa::Error>(())
```

## Observability: `Metrics` and `MemberView`

[`Replica::metrics`](crate::Replica::metrics) returns cumulative counters (monotonic per
incarnation) and gauges, and [`Replica::members`](crate::Replica::members) returns one
[`MemberView`](crate::MemberView) per member in active leader order (preferred proposer at
index `0`, deputy at index `1` when healthy).

### Key metrics to watch

| Signal | Fields in `Metrics` | Healthy baseline & anomaly meaning |
|---|---|---|
| Leadership & fast path | `epoch`, `leader_position`, `slots_decided`, `fast_path_decisions`, `placement_moves` | `fast_path_decisions / slots_decided` near `1.0` in steady state (`leader_position == 0` on the leader, `members.len()` on an observer). |
| Forwarding & hedging | `forwarded`, `hedged`, `hedges_at_bound`, `suspicions`, `forward_resends`, `forward_resent_bytes` | Rising `hedged` with a healthy leader means `hedge_max` is too tight; rising `forward_resends` signals packet loss or link saturation. |
| Disk & pipeline health | `stepped_aside`, `in_flight_slots`, `pipeline_adjustments` | Non-zero `stepped_aside` indicates local disk stalls while peers kept deciding; `in_flight_slots` tracks active concurrency `1..=max_in_flight_slots`. |
| Retransmits & references | `retransmits`, `catch_up_retries`, `data_sent`, `fetches`, `fetch_retries`, `fetches_served`, `parked_requests` | Sustained `retransmits` indicates loss or link saturation; high `fetches` / `parked_requests` on a quiet WAN suggests raising `inline_batch_bytes`. |
| Memory & integrity | `retained_slots`, `live_registers`, `messages_rejected`, `corrupt_batches` | Unbounded `retained_slots` growth means snapshots/compaction are not running; `corrupt_batches` must stay `0`. |

```rust
use bytes::Bytes;
use quepaxa::{Action, Config, Frame, Input, NodeId, Replica, Timestamp};

# fn settle_one(r: &mut Replica, disk: &mut Vec<Bytes>) -> Result<(), quepaxa::Error> {
#     let mut actions = Vec::new();
#     r.poll_actions(&mut actions);
#     while !actions.is_empty() {
#         for action in std::mem::take(&mut actions) {
#             if let Action::Persist { id, records, mode, .. } = action {
#                 if mode.is_replace() { disk.clear(); }
#                 disk.extend(records.into_iter().map(Frame::into_bytes));
#                 r.handle(Timestamp(10), Input::Persisted(id))?;
#             }
#         }
#         r.poll_actions(&mut actions);
#     }
#     Ok(())
# }
let cfg = Config::new(*b"metrics-demo-001", NodeId(0), vec![NodeId(0)], [99; 32]);
let mut replica = Replica::bootstrap(cfg, Timestamp(0))?;
let mut disk = Vec::new();
settle_one(&mut replica, &mut disk)?;

replica.propose(Timestamp(10), Bytes::from_static(b"op-1"))?;
settle_one(&mut replica, &mut disk)?;

let m = replica.metrics();
assert_eq!(m.epoch, 0);
assert_eq!(m.leader_position, 0);
assert_eq!(m.slots_decided, 1);
assert_eq!(m.fast_path_decisions, 1);
assert_eq!(m.corrupt_batches, 0);
assert_eq!(m.retained_slots, 1);

let view = replica.members();
assert_eq!(view.len(), 1);
assert_eq!(view[0].id, NodeId(0));
assert_eq!(view[0].committed, Some(1));
# Ok::<(), quepaxa::Error>(())
```
