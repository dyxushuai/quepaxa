# Design tradeoffs against the QuePaxa paper (SOSP 2023)

The 4-phase single-slot consensus core ([`proposer.rs`](../crates/quepaxa/src/proposer.rs), [`recorder.rs`](../crates/quepaxa/src/recorder.rs)) implements *QuePaxa: Escaping the Tyranny of Timeouts in Consensus* (Tennage et al., SOSP 2023) directly (see [`protocol.md`](../crates/quepaxa/docs/protocol.md) and [`verification/README.md`](../verification/README.md)). This document records every deliberate deviation, production extension, and non-goal alongside its tradeoff, operational boundary, and verification evidence.

## Summary

| Area | Paper baseline | This crate | Kind |
|---|---|---|---|
| Submission and hedging | Client broadcasts to all `N` replicas; followers wait `k · δ` locally | Single-endpoint ingress; replica-side `Forward`, `ForwardAck`, adaptive hedging, deputy handoff, disk `StepAside` | Measured design choice |
| Hedge delay `δ` and resends | Fixed base `δ` (or bandit-tuned); unfloored resends | `δ = 4×` smoothed unhedged commit latency in `[hedge_min, hedge_max]`, `busy_delay`, `4 · hedge_max` cap, RTT-floored resend backoff | Refinement |
| Leader placement | Multi-armed bandit: `2n + 1` epoch round-robin exploration | `RttProbe` cost ranking first; tail-latency exploration only for RTT-tied members (`> 3σ` and `10%`) | Measured deviation |
| Crash model and durability | Crash-stop | Crash-recovery: `Incarnation` barrier, durable `Reservation` fence, structural persist-before-send `Gate` | Production extension |
| Failure acceleration | Hedging and §5.3 monitoring | Log-derived rotation after 8 missed slots, silent-leader deputy handoff, stuck-disk `StepAside` / `SharedStall` | Production extension |
| Batching, decisions, pipelining | §6.1 batch dissemination; §8 complementary auto-tuning | Inline `≤ inline_batch_bytes` (1024 B), out-of-line `Data`/`Ref` above it; key-only `Decided`; opt-in `in_flight_slots` tuner | Refinement & extension |
| Reads and observers | Not covered | Slot-free `read_barrier` + pull-based observers; zero-RTT quorum leases rejected | Production extension & non-goal |
| Membership, snapshots, DR | "Standard practices" (§6) and log compaction (§7.1) | Log-embedded epochs at `slot + 64` with generation check; app snapshots + `core_state`; `recover_new_cluster` | Production extension |
| Fast-path quorums & verification | Flexible quorums (fn. 6); Promela/SPIN (App. D) | Standard majorities only; TLA+/TLAPS, Verus, property tests (`proptest`), and Rust model checker + DST | Non-goal & substitution |

---

## 1. Submission and hedging placement (§3.1 fn. 1, §5.2)

| Dimension | Paper baseline | Client-side hedging (e.g., Cloudflare Meerkat) | This crate (replica-side forward + hedging) |
|---|---|---|---|
| Steady-state write fan-out | `N` copies (client broadcasts to all replicas; fn. 1 notes leader-first) | `1` copy (client sends to leader, waits hedge timeout before fallback) | `1` copy (if client hits leader) or `1` directed `Forward` (if client hits follower) |
| Core state-machine complexity | Low | Low (core handles 4-phase consensus only) | Higher (`Forward`, `ForwardAck`, `busy_delay`, deputy handoff, `StepAside`) |
| Client assumptions | Client knows all `N` replicas | Fat, topology-aware SDK owning leader view, timers, and retry fan-out | Thin single-connection client (compatible with etcd gRPC and C FFI) |
| Client → ingress/leader link fault | Immune (already broadcast to all) | Immune (client hedges after timeout, paying an extra client → follower hop) | Client must retry to another replica; application deduplicates |

- **Paper baseline.** Clients submit commands to every replica, and non-leader proposers wait `k · δ` locally before proposing (§3.1 fn. 1 notes sending to the leader first and others on timeout as an optimization).
- **Our choice.** Clients submit to any single replica via [`Replica::propose`](../crates/quepaxa/src/replica/api.rs). Followers forward batches to the preferred proposer with numbered `Forward` messages, await coalesced `ForwardAck`s, hedge locally only when an entry remains uncommitted past the delay rules, hand off to the deputy if the target goes silent, and suppress hedges during `SharedStall` ([`proposing.rs`](../crates/quepaxa/src/replica/proposing.rs), [`watch.rs`](../crates/quepaxa/src/replica/watch.rs), [`forwards.rs`](../crates/quepaxa/src/replica/watch/forwards.rs)).
- **Tradeoffs and boundaries.**
  - **Why not paper broadcast or client-side hedging.** Directed forwarding avoids `N×` steady-state ingress fan-out (the motivation cited for client-side hedging in Cloudflare's [Choosing QuePaxa](https://blog.cloudflare.com/choosing-quepaxa/)) without requiring a fat, topology-aware client SDK, keeping `quepaxa` usable behind standard single-endpoint protocols (etcd v3 gRPC in [`examples/kv-tokio`](../examples/kv-tokio)) and thin C FFI callers.
  - **Cross-replica deduplication boundary.** `Replica::propose` guarantees at-most-once commit only for the single `ProposalId` assigned by one ingress replica. If a client retries or hedges the same logical write across *different* replicas (for instance after an ingress replica crash or link drop), each replica assigns a distinct `ProposalId` and consensus can commit the write twice; idempotent deduplication across replicas belongs in the application state machine.
  - **Double-hedging-delay caveat.** Topology-aware callers can query [`Replica::members`](../crates/quepaxa/src/replica/api.rs) (ordered with the preferred proposer at `members[0]`) to route writes directly to `members[0]` and eliminate the forwarding hop. Layering client-side hedging onto a follower's `Replica::propose`, however, stacks a client hedge wait on top of the follower's own forward/hedge delay; an additive local-propose option is intentionally deferred under YAGNI until a concrete fat-client caller requires it.
  - **Complexity freeze.** Replica-side hedging heuristics carry substantial state-space cost and are frozen for 1.0 rather than extended with further heuristics.
- **Evidence.** [`proposing.rs`](../crates/quepaxa/src/replica/proposing.rs), [`watch.rs`](../crates/quepaxa/src/replica/watch.rs), [`verification/canaries.tsv`](../verification/canaries.tsv), and overload/degraded-leader runs in [`benchmarks.md`](benchmarks.md).

## 2. Adaptive hedge delay `δ` and RTT-floored resends (§5.2)

- **Paper baseline.** A single base hedging delay `δ` (fixed `leaderTimeout` in the paper's prototype or tuned as part of §5.3's bandit), with fixed-interval resends.
- **Our choice.** `δ` adapts to `4×` the smoothed commit latency of unhedged entries within `[hedge_min, hedge_max]`. While a target keeps deciding slots, acknowledged entries wait `busy_delay = max(δ, min(4 · δ, hedge_max))` measured from the target's last decision, bounded at `4 · hedge_max` after the forward (or disk recovery). Record resends and unacknowledged forward retries back off exponentially from an RTT-aware floor up to `hedge_max`.
- **Tradeoffs and boundaries.** Prevents WAN hedge storms and egress collapse under capped links without manual per-deployment delay tuning, while keeping safety invariants `FR1–FR4` independent of clocks or timers. Bad timer settings affect latency and bandwidth only, never safety.
- **Evidence.** [`watch.rs`](../crates/quepaxa/src/replica/watch.rs), [`forwards.rs`](../crates/quepaxa/src/replica/watch/forwards.rs), [`proposing.rs`](../crates/quepaxa/src/replica/proposing.rs), and the `#231` capped-link overload benchmark in [`benchmarks.md`](benchmarks.md).

## 3. Leader placement: RTT prior + tail-latency exploration vs. multi-armed bandit (§5.3, fn. 7)

- **Paper baseline.** §5.3 tunes the leader schedule as a multi-armed bandit over fixed-length epochs: round-robin exploration across all `n` members (two epochs each over the first `2n + 1` epochs), sorting by observed epoch completion time, and re-exploring when the leader falls behind.
- **Our choice** *(measured deviation)*. When `Config::placement` is enabled, members exchange `RttProbe`/`RttReply` messages while writes flow and rank candidates by write-rate-weighted client-to-leader plus leader-to-majority RTT cost ([`ranking.rs`](../crates/quepaxa/src/replica/placement/ranking.rs)). The leader moves when another candidate costs `≤ 80%` of the current leader and saves `> 5 ms` per write over `placement_sustain` (outside `placement_hold`). Only candidates indistinguishable by RTT (within `10%` plus `5 ms` per write) are explored—one sustained period each—and ranked by writers' p90 commit latency, switching only when the current leader is slower by more than three standard errors and `> 10%` ([`policy.rs`](../crates/quepaxa/src/replica/placement/policy.rs)).
- **Tradeoffs and boundaries.** Across WAN regions, RTT probing already separates candidates without forcing steady-state traffic through distant leaders via blind round-robin exploration; within one RTT tier, tail exploration still detects CPU- or disk-throttled leaders. Non-leader measurements expire after eight holds (`STALE_HOLDS = 8`); a follower-tail re-exploration trigger (§5.3 fn. 7) was tested (`wan.sh speedup`, `#206`) and rejected because a throttled follower's commit p90 remained within `0.3 ms` of peers and carried no signal of its speed as leader.
- **Evidence.** [`placement.rs`](../crates/quepaxa/src/replica/placement.rs), [`policy.rs`](../crates/quepaxa/src/replica/placement/policy.rs), [`ranking.rs`](../crates/quepaxa/src/replica/placement/ranking.rs), [`tuning.md`](../crates/quepaxa/docs/tuning.md), and [`benchmarks.md`](benchmarks.md).

## 4. Crash-recovery durability vs. crash-stop model (§3.2)

- **Paper baseline.** QuePaxa's SOSP 2023 formulation assumes crash-stop replicas and does not specify durable write fences across restarts.
- **Our choice** *(extension)*. Replicas persist a monotonic `Record::Incarnation` barrier on startup, a durable `Record::Reservation` fence before a leader uses `LEADER_PRIORITY`, and every register update (`Record::Recorder`), decision, checkpoint, or referenced `Data` record through [`Gate`](../crates/quepaxa/src/replica/gate.rs) before emitting any dependent outbound message or internal effect (`Action::Persist { id, records, then, replace }`). Restarted replicas recover through `Phase::Recovering` until a majority answers ([`recovery.rs`](../crates/quepaxa/src/replica/recovery.rs)).
- **Tradeoffs and boundaries.** Adds critical-path `fsync` latency (one to two `fsync`s per commit under group commit in [`examples/kv-tokio`](../examples/kv-tokio)) and requires hosts to uphold the four storage promises in [`durability.md`](../crates/quepaxa/docs/durability.md), in exchange for crash-recovery safety across power loss and torn tails.
- **Evidence.** [`adr/0002-persist-before-send.md`](adr/0002-persist-before-send.md), [`gate.rs`](../crates/quepaxa/src/replica/gate.rs), [`recovery.rs`](../crates/quepaxa/src/replica/recovery.rs), [`durability.md`](../crates/quepaxa/docs/durability.md), [`verification/verus/gate.rs`](../verification/verus/gate.rs), and [`verification/verus/recovery.rs`](../verification/verus/recovery.rs).

## 5. Failure acceleration beyond pure hedging

- **Paper baseline.** Failure handling relies on hedging and §5.3's epoch monitoring.
- **Our choice** *(extension)*. Three deterministic or local mechanisms accelerate recovery without elections or safety impact: (1) log-derived rotation moves the leader to the back after eight consecutive decided slots that it did not lead ([`schedule.rs`](../crates/quepaxa/src/schedule.rs)); (2) a follower suspecting a silent target forwards pending entries to the deputy (`members[1]` or next unsuspected member) so one proposer drives them instead of all followers contending ([`watch.rs`](../crates/quepaxa/src/replica/watch.rs)); (3) a leader whose own disk stalls (`Health::Stuck`) stops acknowledging forwards and hands entries to the next member until its disk recovers, while `Health::SharedStall` suppresses hedges when all disks appear stalled ([`watch/disk.rs`](../crates/quepaxa/src/replica/watch/disk.rs)).
- **Tradeoffs and boundaries.** Delivers sub-second recovery on leader loss and isolates single-node disk stalls without multi-follower contention, at the cost of extra state (`Watch`, `Disk`, `StepAside`) that is verified not to touch safety invariants.
- **Evidence.** [`schedule.rs`](../crates/quepaxa/src/schedule.rs), [`watch.rs`](../crates/quepaxa/src/replica/watch.rs), [`watch/disk.rs`](../crates/quepaxa/src/replica/watch/disk.rs), and [`verification/verus/disk_health.rs`](../verification/verus/disk_health.rs).

## 6. Batch dissemination, key-only `Decided`, and online pipeline tuning (§6.1, §8)

- **Paper baseline.** §6.1 proposes disseminating batches to all replicas and running consensus on batch IDs; §8 notes automated tuning of batch size and pipeline length as complementary future work.
- **Our choice** *(refinement & extension)*.
  - **Hybrid inline / batch-ID threshold.** Entries `≤ Config::inline_batch_bytes` (default `1024 B`, or `u32::MAX` to keep all inline) and all control entries stay inline; larger application chunks travel out-of-line as `Data` batches referenced by 33-byte `Ref` items with rule-R/rule-P custody parking ([`content.rs`](../crates/quepaxa/src/content.rs), [`custody.rs`](../crates/quepaxa/src/replica/custody.rs)).
  - **Key-only `Decided`.** `Decided` announcements carry `ValueKey` and priority without repeating payload bytes; peers missing the payload pull via `CatchUp` ([`log.rs`](../crates/quepaxa/src/replica/log.rs)).
  - **Opt-in `in_flight_slots` tuner.** `Config::tune_in_flight_slots` adapts active slot concurrency over a power-of-two ladder within `1..=max_in_flight_slots` ([`pipeline_tuner.rs`](../crates/quepaxa/src/pipeline_tuner.rs)), while `max_batch_bytes` stays static (`1 MiB` default).
- **Tradeoffs and boundaries.** Avoids extra fetch round trips and `Data` pin overhead on small commands while sustaining link line rate on large payloads; dynamic `max_batch_bytes` tuning was left out to keep wire/frame bounds predictable.
- **Evidence.** [`content.rs`](../crates/quepaxa/src/content.rs), [`custody.rs`](../crates/quepaxa/src/replica/custody.rs), [`pipeline_tuner.rs`](../crates/quepaxa/src/pipeline_tuner.rs), [`verification/tla/ContentProof.tla`](../verification/tla/ContentProof.tla), and [`benchmarks.md`](benchmarks.md).

## 7. Linearizable reads, observers, and no zero-RTT quorum leases

- **Paper baseline.** The SOSP 2023 paper covers log replication and does not specify linearizable reads or non-voting observers.
- **Our choice** *(extension + explicit non-goal)*. Any replica serves linearizable reads without allocating a log slot via [`Replica::read_barrier`](../crates/quepaxa/src/replica/api.rs), collecting recorders' in-memory high-water marks from a majority and emitting `Action::ReadReady` once the local prefix catches up ([`reads.rs`](../crates/quepaxa/src/replica/reads.rs)). Non-voting observers follow the log via `Config::follow_interval` `CatchUp` polling and serve local quorum reads ([`follow.rs`](../crates/quepaxa/src/replica/follow.rs)).
- **Tradeoffs and boundaries.** Zero-RTT quorum leases were evaluated and rejected: clock-free leases violate liveness (`FR5`) when a leaseholder crashes before expiry, whereas clock-bounded leases couple safety (`FR2`) to physical clocks, breaking the timing-free safety invariant enforced by [`architecture.rs`](../crates/quepaxa/tests/architecture.rs). A read barrier pays one majority RTT without disk writes.
- **Evidence.** [`reads.md`](../crates/quepaxa/docs/reads.md), [`reads.rs`](../crates/quepaxa/src/replica/reads.rs), [`follow.rs`](../crates/quepaxa/src/replica/follow.rs), [`verification/tla/ReadsProof.tla`](../verification/tla/ReadsProof.tla), and [`architecture.rs`](../crates/quepaxa/tests/architecture.rs).

## 8. Dynamic membership, snapshots, and disaster recovery (§6, §7.1)

- **Paper baseline.** §6 defers reconfiguration to standard practices and §7.1 adapts Rabia-style log compaction.
- **Our choice** *(extension)*. Membership and leader-order changes travel as log entries taking effect at `decided_slot + 64` (`LAG`), guarded by a schedule generation check against stale proposals ([`membership.md`](../crates/quepaxa/docs/membership.md), [`schedule.rs`](../crates/quepaxa/src/schedule.rs)). Log compaction pairs application-owned snapshots with opaque `Replica::core_state()` via `Replica::compact` (emitting an atomic `replace: true` checkpoint) and `Replica::install_snapshot` ([`snapshots.md`](../crates/quepaxa/docs/snapshots.md)). [`Replica::recover_new_cluster`](../crates/quepaxa/src/replica/api.rs) supports disaster recovery and group splits from a snapshot's `(through, core_state)`.
- **Tradeoffs and boundaries.** The `64`-slot lag bounds `max_in_flight_slots <= 64` so every proposer knows a slot's member set before touching it, avoiding separate view-change barriers at the cost of filling up to 64 idle slots during quiet reconfigurations.
- **Evidence.** [`membership.md`](../crates/quepaxa/docs/membership.md), [`snapshots.md`](../crates/quepaxa/docs/snapshots.md), [`verification/tla/MembershipProof.tla`](../verification/tla/MembershipProof.tla), and [`verification/verus/schedule.rs`](../verification/verus/schedule.rs).

## 9. Explicit non-goals and verification substitutions

- **Flexible fast-path quorums (paper fn. 6).** Not planned; this crate uses standard majorities (`⌊n / 2⌋ + 1`) so fast-path, slow-path, and read-barrier quorums share one intersection rule.
- **Byzantine faults and vote-only witnesses.** Out of scope (see [`README.md`](../README.md)).
- **Promela/SPIN (paper App. D).** Replaced by independent TLA+/TLAPS machine-checked safety proofs ([`QuePaxaProof.tla`](../verification/tla/QuePaxaProof.tla)), Verus deductive proofs, property-based tests (`proptest`), and a deterministic simulator + delay-bounded model checker running directly over production Rust code ([`verification/README.md`](../verification/README.md)).
