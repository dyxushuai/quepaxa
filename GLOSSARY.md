# Glossary

This reference defines the terms used across `quepaxa`, `quepaxa-multi`, `quepaxa-ffi`, and `examples/kv-tokio`.
Public APIs in `crates/quepaxa` and `crates/quepaxa-multi` forbid Raft-family terms (`lease_read`, `read_index`, `raft_term`, `journal`, `wal`), as enforced by [`crates/quepaxa/tests/architecture.rs`](crates/quepaxa/tests/architecture.rs).

## Core consensus (`quepaxa`)

| Term | Definition | Analog to avoid in core public APIs |
|---|---|---|
| Replica | One cluster node (`quepaxa::Replica`) that runs a proposer and a recorder for each slot. | Node, Peer |
| Slot | One log index (`Slot(u64)`) decided by a single consensus instance and emitted in order. | Log index |
| Step | Logical clock of a slot (`4 * round + phase`), starting at round 1, phase 0 (`step = 4`). | Ballot, Term |
| Priority | `u64` ordering candidate values within a step. `LEADER_PRIORITY` (`u64::MAX`) is reserved for the preferred proposer in step 4; all other proposals draw a ChaCha20 priority in `[1, LEADER_PRIORITY - 1]`. | Proposal number |
| Preferred proposer (leader) | Member at index 0 of a slot's active leader order. Holds `LEADER_PRIORITY` in step 4 for a one-round-trip fast path, without an exclusive writer lock or elections. | Exclusive leader |
| Deputy | Member at index 1 (or the next unsuspected member) of the leader order that receives forwarded entries when the preferred proposer is suspected or steps aside. | Candidate |
| Recorder | Passive role per slot holding one `Register` (`step`, `first`, `agg`, `prev_agg`) whose durable records enforce safety (`FR1` to `FR4`). | Acceptor |
| Proposer | Active role driving a slot through phases 0 to 3 across a majority of recorders without durable state of its own. | Proposer |
| Batch | Encoded list of entries proposed and decided in one slot (`Frame` or `Bytes`). | Log entry |
| `ValueKey` | Tuple `(origin: NodeId, incarnation: u64, seq: u64)` uniquely identifying a proposed value so `Decided` and `WireProposal` can elide duplicate bytes. | None |
| `DataId` | Tuple `(origin: NodeId, incarnation: u64, seq: u64)` identifying an out-of-line data batch referenced by `ENTRY_REF` (`Config::inline_batch_bytes`). | None |
| Epoch | Contiguous range of slots sharing one member set and initial leader order (`Epoch 0` comes from `Config`). Only `Action::Reconfigured` increments `epoch`, taking effect at `decided_slot + 64`. | `raft_term` (banned in public API) |
| Generation | Monotonic count of schedule changes (applied reconfigurations and missed-slot rotations) used to reject stale changes with `DropReason::Superseded`. | None |
| Incarnation | Per-replica monotonic restart counter (`Record::Incarnation`), initialized at `1` on `Replica::bootstrap` and incremented on each `Replica::new` recovery so new `ProposalId`s and top-priority `Reservation`s never collide with pre-crash state. | None |
| Reservation | Durable fence (`Record::Reservation { through }`) persisted before a preferred proposer uses `LEADER_PRIORITY` up to slot `through`. | None |
| Hedging | Speculative proposal of forwarded entries by a follower when the target has not committed them: after `δ` (or `busy_delay` = `max(δ, min(4 * δ, hedge_max))` when another slot decided since the forward, measured from that decision if acknowledged), bounded at `4 * hedge_max` after the forward or disk recovery. | Election timeout |
| Step-aside | Action where a target whose own disk stalls (`4 * δ`, capped at `hedge_max`, while peers still decide) stops acknowledging forwards and routes entries to the next member until its disk recovers. | Leader step-down |
| Read barrier | Linearizable quorum read (`Replica::read_barrier` emitting `Action::ReadReady`) without allocating a log slot. | `read_index`, `lease_read` (banned in public API) |
| Observer | Non-voting replica outside `members` (`Config::follow_interval > 0`) that catches up with `CatchUp` without holding recorder registers or voting. | Learner |
| Retirement | Safe shutdown signal (`Action::Retired { epoch }`) emitted to a removed replica once a majority of the new epoch durably holds all prior slots and a barrier commits. | None |
| Watermarks | Ordered log bounds in `LogState`: `floor <= emitted <= committed` and `floor <= held <= committed` (`emitted <= held` whenever no corrupt-content slot was skipped during emission): snapshot floor, emitted `Commit`s, decided slots with durable `Data` bytes, and contiguous decided prefix. | Commit index, Apply index |
| Records and persist | Opaque Durable v4 frames (`Action::Persist { id, records, then, replace }`) written and synced by the caller before sending `Input::Persisted(id)`. | `journal`, `wal` (banned in core public API; `examples/kv-tokio` calls its segmented log `QWAL`) |

## Multi-group and host runtime (`quepaxa-multi`, `examples/kv-tokio`)

| Term | Definition |
|---|---|
| `GroupId` | `u64` logical consensus group identifier encoded in `cluster_id[0..8]` little-endian for `quepaxa-multi` routing. |
| Shard (`MultiShard`) | Single-owner partition (`ShardId(u32)`) running a lock-free `quepaxa_multi::MultiShard` loop over its assigned groups (`shard_for_group`). |
| `Router` | Zero-copy packet classifier inspecting the 50-byte Wire v5 header (`quepaxa::peek_header`) and mapping `cluster_id` to `(GroupId, ShardId)`. |
| `PersistBatch` | Coalesced cross-group durability request (`BatchPersistId`, per-group `GroupPersist` records, and gated `then` frames) flushed in one group-commit sync and acknowledged in strict per-group FIFO order (Scheme A). |
| `SnapshotBudget` | Bounded permit allocator (`max_concurrent`, `max_inflight_bytes`, bounded FIFO waiter queue deduplicated by `(group, peer)`) isolating background neighbor snapshot transfers from foreground latency. |
| `SplitState` and `MergeState` | Deterministic apply-site lifecycle state machines in `quepaxa-multi` for online range splits and three-phase group merges (`Replica::read_barrier` drain before retiring source). |
| `QWAL` | Segmented, 512-byte sector-aligned group-commit write-ahead log (`wal-<seq:016>.seg`) in `examples/kv-tokio/src/wal` (`VectoredSyncBackend` and Linux `IoUringBackend`). |
