# Changelog

All notable changes to this project are documented here. The project follows
[Semantic Versioning](https://semver.org/).

## 1.0.0-rc.3 (2026-12-17)

1.0 release candidate 3 freezes the 1.0 Rust APIs, binary formats (Wire v5, Durable v4, CoreState v7, QWAL v1), and C ABI 2.0; closes all whole-project adversarial audit findings across consensus core, durability, QWAL, multi-group lifecycle, FFI, and release packaging; optimizes CI and nightly assurance pipelines; and expands formal proofs and regression coverage.

- `quepaxa` (#341, #342, #343, #349, #350):
  - Freeze 1.0 public API types, config sub-models, error variants, and golden Wire v5 / Durable v4 / CoreState v7 compatibility fixtures.
  - Echo `req_incarnation` in Wire v5 `RecordReply`, fix observer inline forwarding above `inline_batch_bytes`, bound `ForwardAck` / `RttProbe` wire sizes, and fix singleton shrink recovery probe loop (#349).
  - Add Durable v4 `Record::Genesis` (`KIND_GENESIS = 8`) validated fail-closed on recovery (`LeaderOrderMismatch` / `GenesisConfigMismatch`), persist replica-local `was_member` in `Record::Compacted`, enforce `MAX_BATCH_BYTES` without narrowing casts, and clamp `MAX_NEXT_SLOT` (#350).
  - Parallelize SSE4.2 CRC-32C with GF(2) CRC combination (`crc32c_combine`) and precomputed payload CRCs, trim hot-path allocations, and simplify codec, batch, durable, and message dispatch paths.
  - Exclude workspace-wide tests (`tests/architecture.rs`, `tests/verification_invariants.rs`) from the published crates.io tarball so standalone tarball builds and tests pass cleanly.
- `quepaxa-multi` 1.0.0-rc.3 (#341, #342, #343, #352):
  - Align `quepaxa-multi` to workspace version `1.0.0-rc.3` with an exact `quepaxa = "=1.0.0-rc.3"` prerelease pin.
  - Emit `SplitAborted` on fence/remove from `SplitState::Ready`, unify per-group and shard backpressure across all proposal paths, add `SnapshotBudget::revalidate_or_requeue`, and eliminate idle observer poll starvation via round-robin cursor rotation (#352).
- `quepaxa-ffi` (C ABI 2.0, #341, #342, #343, #353):
  - Bump and freeze **C ABI 2.0** (`0x0002_0000`), require `qpx_poll` to be drained to `QPX_EMPTY` before `qpx_emitted_index` / `qpx_core_state` (`QPX_ERR_NOT_DRAINED`), document `QPX_PERSIST_REPLACE` durability ordering and `qpx_storage_failed` recovery in `quepaxa.h`, and map `Error::OutOfRange` to `QPX_ERR_INVALID_ARGUMENT` (#353).
  - Pin `quepaxa = "=1.0.0-rc.3"` for prerelease consistency.
- `examples/kv-tokio` (#341, #342, #351, #352):
  - Harden QWAL v1 crash safety: unconditionally `sync_all()` recovered active tail segments, coalesce multi-batch writes into one atomic WAL commit (`FLAG_COALESCED`), add non-zero 8-byte per-sector prefixes (`QWS1` + `sector_idx`) to distinguish unwritten sectors from all-zero payloads, and remove old GC segments before mutating `segments` (#351).
  - Harden multi-group split/merge/bootstrap/snapshot safety: add replicated target-side `Request::MergeAbort` attempt fence before `MergeUnfreeze`, share node-wide `known_groups` with `save_fresh_seed` overwrite guards, block parent merge while child split seeds are in flight, map `Reply::Unknown` to an explicit `ERR outcome unknown` line reply, persist atomic `QGEN` v1 `genesis_manifest.bin` on `--bootstrap`, reconcile `absorbed_sources` and `completed_splits` (`QRNG` v3) on peer snapshots and startup, validate child `Config` (including `MAX_MEMBERS`) before committing splits, and cap compaction snapshots to `MAX_SNAPSHOT_REASSEMBLY_BYTES` (#352).
- `verification`, CI, docs, and release (#341–#348):
  - Optimize CI (~20m) and nightly (~28m) pipelines and `cargo-mutants` (`[profile.mutants-fast]` + staged `verification/mutants-run.sh`), tighten `release.yml` to verify the latest `workflow_dispatch` on `release/<version>`, verify exact per-target static+shared FFI artifacts without `|| true`, and sanitize archive names for branch dispatches.

## 1.0.0-rc.2 (2026-12-10)

1.0 release candidate 2 adds multi-group pre-adaptation in `quepaxa`, the `quepaxa-multi 0.1.0`
multi-group coordinator crate, multi-shard `kv-tokio` with a segmented `io_uring` group-commit
WAL, multi-group redlines and comparable LAN/WAN benchmarks, EGM directory contracts, and
1.0 audit-readiness hardening across core, multi, FFI, `kv-tokio`, verification, and CI.

- `quepaxa` (#324, #325, #326, #327, #335, #337, #338, #339):
  - Upgrade to **Wire v5** (`HEADER_LEN = 50` with `[4..8]` per-packet Castagnoli CRC-32C and `[40..48]` `from_incarnation`), **CoreState v7** (trailing 4-byte CRC-32C), `Schedule::decode` bounds (`history_len <= LAG + 1`, reject `epoch == 0 && epoch_from > 0`), and `epoch.saturating_sub(1)`.
  - Add anti-amnesia restart protection: require `Replica::bootstrap` for fresh cluster genesis (`Replica::new` rejects empty durable state), detect `peer_incarnations` regressions after authenticated packet checks, and mix sorted `members`, `leader_order`, and `max_batch_bytes` into `Config::wire_cluster_id()[8..16]` while keeping `[0..8]` intact for shard routing.
  - Harden fast-path leader checks (`f.key == self.p.key`), occupied-slot `ProposerRole::Follower` initialization, content mismatch eviction/re-fetch, and replica fencing on persistent decode failures.
  - Isolate model-checking instrumentation behind `--cfg=quepaxa_model` instead of a public `model` Cargo feature, mark `Outbound`, `Entry`, and `PacketHeader` `#[non_exhaustive]`, enforce global unpinned content cache byte caps, `DataId.origin` validation, `Config::max_outstanding_bytes` admission/forward caps, and `OutboundClass` coalescing order, and extract timing-free `reservation` and `rules` safety modules.
  - Add `Replica::is_idle` (quiescence check guaranteeing `Replica::next_deadline() == None`
    when idle), `Replica::note_peer_rtt`, and `Config::probe_peer_rtt` (`true` by default)
    so multi-group hosts can probe physical peer RTT once per node and seed cold
    `request_rtt` and local placement RTT without per-group `RttProbe` storms.
  - Box cold optional `Replica` fields (`tuner: Option<Box<PipelineTuner>>` and
    `placement: Option<Box<Placement>>`) to shrink per-group footprint when online tuning and
    placement are disabled, and document `Replica::read_barrier` merge-drain semantics vs
    `Action::Retired`.
  - Add `Hash` and `#[must_use]` on `Error` plus recovery predicates (`Error::is_retryable`,
    `Error::requires_restart`, `Error::is_driver_bug`); deduplicate batch, gate, recovery,
    and `peer_io` helpers; and expand unit and property tests covering Wire v5, Durable v4,
    and CoreState v7 mutant gaps.
- `quepaxa-multi` 0.1.0 (#328, #338, #339):
  - Add the `#![no_std]` (`alloc`) multi-group coordinator crate (`crates/quepaxa-multi`) with
    zero-copy `peek_header` and `Router` routing, single-owner lock-free `MultiShard`
    scheduling, active-only timer management with zero-wakeup quiescence, cross-group
    `PersistBatch` coalescing, priority-ordered `OutboundBatch` aggregation, `SnapshotBudget`
    throttling, `WindowCoordinator` and `RttCache`, two-tier backpressure, and apply-site
    Split and Merge lifecycle state machines (`SplitState`, `MergeState`).
  - Enforce **Scheme A** strict per-group FIFO persist acknowledgements (`next_persist_id`, `MultiError::OutOfOrderPersist`) and eliminate batch error early-return drops in `handle_persisted` / `handle_timeout`.
  - Harden split/merge lifecycle barriers (`GroupMerging` freeze, `target` validation, `cancel_split` rejection in `Proposed`, cross-shard `SplitMarker`), emit `Dropped` on `remove_group`, cap `PersistBatch` bytes, deduplicate/bound `SnapshotBudget::waiters`, and count unknown replica actions.
  - Add `quepaxa-sim` multi-group DST suites (`multi_group`, `multi_recovery`,
    `multi_edge_cases`, `split_oracle_regression`) and extend `crates/quepaxa/tests/architecture.rs`
    to enforce `quepaxa-multi` `#![no_std]` and timing-free safety invariants.
- `quepaxa-ffi` (ABI 1.2, #338, #339):
  - Add `QPX_CONFIG_FOLLOW_INTERVAL_NS`, `QPX_CONFIG_PROBE_PEER_RTT`, `QPX_CONFIG_BOOTSTRAP`, `QPX_ACTION_UNKNOWN`, and `AtomicBool` concurrent-call `QPX_ERR_BUSY` protection plus C11 `_Static_assert` ABI freeze checks.
- `examples/kv-tokio` (#329, #330, #338, #339):
  - Add multi-shard `ShardWorker` pool (`multi_node`), QoS stream routing (`peer_io::router`),
    segmented `QWAL` v1 group-commit WAL (`wal::WalEngine`, `wal::format`), and Linux
    `io_uring` WAL backend (`wal::uring::IoUringBackend` and `AutoWalBackend` with automatic
    fallback to `VectoredSyncBackend` on `EPERM` or `ENOSYS`), backed by Shuttle concurrency
    and Turmoil multi-group fault-injection tests.
  - Replicate `Request::Split`, `Request::MergeFreeze` (merge drain), and `Request::Absorb` through the consensus log; persist `tombstones.bin` (`QTMB` v1) across WAL GC; reject retired group writes; add QWAL v1 non-zero payload trailer (`LAWQ`) and fix active-tail torn write recovery vs. sealed-segment corruption; add chunked `GroupSnapshotChunk` transfers and GC error isolation; bind mTLS peer SAN URI `urn:quepaxa:node:<id>`; feature-gate dev PKI behind `insecure-dev-tls` with no silent QUIC fallback; isolate admin commands (`--admin-listen`/`--admin-token`); require `--bootstrap` on empty data dirs; switch inbound routing to `try_send` and offloaded disk I/O; and add graceful `SIGTERM`/`SIGINT` shutdown, connection caps, and idle read timeouts.
  - Add `multi-bench`, `examples/kv-tokio/bench/multi-redlines.sh`, and
    `examples/kv-tokio/bench/compare-lan-wan.sh`, recording multi-group redlines (1,024 idle
    groups at 0 timer wakeups and `0.0011%` CPU, `148.56x` to `228.40x` commits per `fsync`,
    and `1.01x` foreground p99 ratio under concurrent neighbor snapshots) and comparable 3-node
    LAN and 50 ms RTT with 1% loss WAN benchmarks against `openraft` and `etcd` in
    [docs/benchmarks.md](docs/benchmarks.md).
- `verification`, CI, and docs (#331, #333, #334, #336, #338, #339):
  - Run `quepaxa-sim` under `--cargo-profile sim` with `--cfg=quepaxa_model`; add asymmetric partition/loss, simultaneous `blackout` crash-restart, and byte-level torn/corrupt disk simulations; enable `prove.sh --strict-drift` and `TLA_CROSS_CHECK=1` (`everystate` vs. `tlc`); pin all GitHub Actions to 40-char commit SHAs; gate `release.yml` on `ci.yml` + `nightly.yml` without build caching, emitting `SHA256SUMS` and build provenance attestations; and align `docs/{formats,transport,durability,operations}.md` and `SECURITY.md`.
  - Add 47 Elephant-Goldfish Model (EGM) directory `README.md`
    contracts across `crates/`, `examples/`, `scripts/`, and `verification/`, update root
    `README.md` with the system overview and boundary table, and bump `serde_json`
    (`1.0.154` to `1.0.157`) in `Cargo.lock` for `cargo deny`.

## 1.0.0-rc.1 — 2026-12-06

1.0 release candidate: C ABI `1.0` freeze, all production source modules within the
500-LOC budget, and full verification gates.

- `quepaxa-ffi`: freeze C ABI at `1.0` (`QPX_ABI_VERSION_MAJOR = 1`,
  `QPX_ABI_VERSION_MINOR = 0`, `qpx_abi_version() == 0x0001_0000`) over the `0.14`
  layout, constants, and exported symbols.
- `quepaxa`, `quepaxa-ffi`: drain all three remaining production 500-LOC ratchets in
  `crates/quepaxa/tests/architecture.rs` by splitting `crates/quepaxa/src/api/config.rs`,
  `crates/quepaxa/src/pipeline_tuner/scoring.rs`, and `crates/quepaxa-ffi/src/handle.rs`.
- Docs & release prep: update crate and README `1.0` stability guarantees; ready for
  promotion via `scripts/check.sh release 1.0.0` followed by `scripts/check.sh tag 1.0.0`.

## 0.12.0 — 2026-12-06

Offline disaster recovery (`Replica::recover_new_cluster`), C ABI `0.14` with zero-copy
2-segment borrowed frame exposure, and `examples/kv-tokio` dual-transport (`TCP`/`mTLS`
and 4-stream `QUIC`) with `QXTP` zero-RTT framing and vectored I/O.

- `quepaxa`: add `Replica::recover_new_cluster` (and `CoreState::decode_for_recovery`)
  for offline recovery into a new `cluster_id`, preserving `next = through + 1` and
  `dedup`, resetting `Schedule` to epoch `0`, and issuing `Action::Persist { replace: true }`.
- `quepaxa-ffi`: bump C ABI to `0.14`; expose borrowed `qpx_bytes head` + `qpx_bytes tail`
  on `qpx_action`, `qpx_action_record`, and `qpx_action_then`; add `qpx_incarnation`,
  `qpx_emitted_index`, `qpx_wire_cluster_id`, `qpx_peek_header` (`qpx_packet_header`),
  `qpx_members_count`, `qpx_member` (`qpx_member_view`), `qpx_propose_leader_order`, and
  `qpx_recover_new_cluster`.
- `kv-tokio`: split `peer_io` into `{mod,tcp,quic,tls,tests}`; add vectored TCP batch
  writes (`write_vectored`), bounded `BytesMut` slab reading (`split_to(len).freeze()`),
  vectored WAL writes (`Log::{append,replace}(&[Frame])`), optional `tokio-rustls` mTLS
  (`--tls-ca`/`--tls-cert`/`--tls-key` and deterministic `--tls-self-signed`), QUIC
  backend (`--transport quic`, `quinn`, 1 connection + 4 unidirectional streams per peer
  with `write_chunks`), ALPN `quepaxa-transport/1`, and 8-byte unidirectional `QXTP`
  stream/connection preface.

## 0.11.0 — 2026-12-06

Zero-copy 2-segment `Frame` API, Format 1.0 (`Wire v4`, `Durable v4` with header CRC-32C,
`CoreState v6`), multi-group routing header inspection, zero-copy broadcast, and
Gate-safe flush-time message coalescing (direct pre-1.0 wire and durable format break).

- `quepaxa`: add 2-segment zero-copy `Frame { head, tail }` with logical equality and
  hash, `Outbound { to, frame }`, and `Action::Persist { id, records: Vec<Frame>, .. }`.
- `quepaxa`: upgrade to Wire v4 (38-byte header with `cluster_id`, `FLAG_BROADCAST`,
  `OutboundClass`, `FLAG_HAS_EXT`, and per-sub-message critical flags / length checks),
  Durable v4 (header-CRC `"QR"` layout with 2-segment `Data`/`Decided`/`Compacted`
  frames and incremental `crc32c_append`), and CoreState v6 (`cluster_id` verification on
  recovery and `install_snapshot`).
- `quepaxa`: expose `PacketHeader`, `peek_header`, and `Replica::wire_cluster_id` for
  zero-copy multi-group packet routing without decoding packet bodies.
- `quepaxa`: encode `Decided`, `Data`, `ReadQuery`, and unrandomized `RecordRequest`
  broadcasts once with `FLAG_BROADCAST` and coalesce small Wire v4 messages per
  `(to, OutboundClass)` strictly inside `Gate` durability fences.
- `quepaxa`, `quepaxa-sim`, `quepaxa-ffi`, `kv-tokio`: adapt workspace drivers, docs,
  examples, and golden compatibility fixtures (`tests/compat_v1.rs`) to `Frame` and
  Format 1.0 (`quepaxa-ffi` keeps C ABI `0.13` via a transitional `scratch` adapter).

## 0.10.2 — 2026-12-04

Internal core and host architecture deepening with explicit state machines and
lower-triangular module boundaries (no public API, C ABI, wire, or durable format
changes).

- `quepaxa` (#309): deepen batch custody behind `replica::custody::Custody`
  (`custody/{fetch,replica}.rs`), replace `Store::insert_untrimmed_with_crc` +
  `trim_origin` with `insert_kept_with_crc`, and make fetch/Rule-P phases explicit
  (`FetchPhase`, `ProposerPhase`).
- `quepaxa` (#311): consolidate RTT probing, tail ranking, and hysteresis policy into
  standalone `replica::placement` (`placement/{ranking,policy}.rs`), encapsulating
  all 13 previously exposed fields.
- `quepaxa` (#312): deepen `replica::watch` (`watch/{disk,forwards,replica}.rs`), unify
  forward-ack ownership under `Forwards` (removing duplicate `Entries::forwarded_unacked`
  bookkeeping), and replace implicit liveness/disk flags with explicit enums
  (`StepAside`, `Suspicion`, `UsualLatency`, `ForwardAckState`, `PeerAck`).
- `quepaxa` (#313): consolidate timing-free FR1–FR4 safety state (`registers`, `log`,
  `Watermarks`, `SnapshotFloor`, dual schedules, `dedup`) into `replica::log_state`
  (`log_state/{watermarks,replay,inspect}.rs`), structurally enforcing
  `floor <= emitted <= held <= committed`.
- `kv-tokio` (#310): deepen internal `peer_io` (Tokio TCP + `turmoil` adapters) and
  `persist` (ADR 0002 group-commit writer with Shuttle tests) modules strictly inside
  `examples/kv-tokio`, replace implicit `Node` state flags with explicit enums, and
  bring every host source file below 500 LOC.
- `docs` & `verification` (#309–#313): document lower-triangular module boundaries in
  `docs/design/axiomatic-design.md` and refresh all affected canary patches and
  `verification/mutants-accepted.txt`.

## 0.10.1 — 2026-12-03

Non-member forward rotation, additive C ABI 0.13 parity, core module splits, expanded
formal verification (`Reads.tla` / `Entries.tla` trace validation, Verus `entries` sync,
CRC unsafe audit, and canary refresh), and refreshed post-v0.10 benchmarks.

- `quepaxa` (#293): rotate non-member forwards and filter routed dedup entries.
- `quepaxa` (#299, #305): split 7 oversized core source files (`batch`, `codec`,
  `schedule`, `replica/{mod,content,proposing,entries}`) below ~500 LOC with no API
  changes, and refresh all stale canary patches.
- `quepaxa-ffi` (#298, #301): bump C ABI to 0.13 (additive), exposing
  `QPX_CONFIG_CONTENT_CACHE_BYTES`, `QPX_OUTBOUND_*`, `qpx_action_then_class`,
  `qpx_set_in_flight_slots`, and `QPX_METRIC_{HEDGES_AT_BOUND,FORWARD_RESENDS,FORWARD_RESENT_BYTES}`.
- `verification` (#289, #290, #294, #295, #296, #297): prove `Reads.tla` safe under
  dynamic membership and leader rotation, add TLA+ trace validation for `Membership.tla`,
  `Content.tla`, `Reads.tla`, and `Entries.tla`, sync the Verus `entries` proof with
  `leave_epoch` and routed dedup, audit `crc.rs` unsafe code, prune accepted mutants,
  and kill diff mutants.
- `docs` & `bench` (#288, #291, #292, #300): add operator guide and Tokio adapter ADR,
  stabilize 64 KiB benchmark RSS/sampling, and refresh `docs/benchmarks.md` with
  post-v0.10 microbenchmarks, loopback sweeps, and leader CPU profile.
- `deps` (#305): update yanked transitive `pin-project-lite` (`0.2.17 -> 0.2.19`) in
  `Cargo.lock`.

## 0.10.0 — 2026-11-30

Hardware-accelerated CRC-32C and core hot-path optimizations, content/proposal/tuner
edge-case fixes (Q1–Q3), expanded Verus and Kani formal proofs, faster simulation and
model checking, and bug-history property tests.

- **Breaking (wire v3, durable v3, pre-1.0 API)**: remove vestigial `Envelope.config_epoch`,
  `WireCtx.config_epoch`, `DecodeError::WrongEpoch`, and the 1-byte `VALUE_INLINE` value
  tag (shrinking the wire envelope from 44 to 36 bytes and bumping `WIRE_VERSION` and
  durable `FORMAT_VERSION` from 2 to 3); add `HAS_REFS` / `HAS_CHANGES` batch header flag
  bits (bits 30 and 29) for `O(1)` fast-path skips; remove the `Config::silent_leader_takeover`
  rollout switch so silent-leader takeover is unconditional. Rolling upgrades from 0.9.x
  are not supported (fresh restart required for v3 wire/durable format).
- `quepaxa` (#281): preserve `Slot(MAX_SLOT)` for `pending_forwards` in `active_waiter_slot`
  and `needed_data_slots` so fetch retries and compaction never downgrade staged forwards
  into spurious `Body::Compacted` / `Action::SnapshotNeeded`, send `in_flight.slot` on
  `fetch_refs_after` upgrades, exclude bulk-stream `Body::Data` from
  `PipelineTuner::on_peer_commit`, ignore out-of-order `peer_committed < last_committed`
  envelopes in `PeerTracker::observe`, and expand property tests, Kani proofs, and
  simulator invariant checks.
- `quepaxa` & `quepaxa-sim` (#282): replace `O(P)` forwarded timer scans with `O(log P)`
  `forwarded_by_time` / `forwarded_unacked` lookups, add `HAS_REFS` / `HAS_CHANGES` batch
  header flags and zero-alloc `all_content_keys`, cache `Schedule::everyone()` and
  `read_member_sets()`, replace `SlotProposer` `BTreeMap`s with reused `Vec`s, shrink
  `own_data` in place, eliminate residual `O(S^2)` walks in `History::observe_replica` and
  `Custody::check_decided`, and replace unbounded `self.trace` strings with a bounded
  streaming-FNV-1a `TraceLog`.
- `quepaxa` (#278): add CPUID-cached SSE4.2 (`x86_64`) and CRC (`aarch64`) hardware
  CRC-32C paths with software fallback, eliminate double CRC passes on content store
  insertion (`insert_with_crc`, `insert_untrimmed_with_crc`), add zero-allocation
  `validate_pieces` for hedge classification, fast-skip empty maps in `earliest_timer()`,
  and add Q1–Q7 bug-regression property tests.
- `quepaxa` (#277): track minimum active-waiter slots so stale cleared `parked` slots
  cannot cause compaction to evict live fetches, release local batches via `lost_slot`
  on `PinError::Mismatch` in `send_requests`, and use saturating arithmetic in
  `PipelineTuner` probe scoring with a `len == 1` fast path in `TailWindow::p90`.
- `verification` (#277): add Verus proofs and seeded mutation checks for `Follow` and
  `content::Store` / `raise_floor_fetches` (`verification/verus/{follow,content}.rs`)
  and Kani harnesses for `PipelineTuner` and `batch` piece/header framing.
- `quepaxa-sim` & `quepaxa-ffi` (#277, #278): optimize simulator and model-checker hot
  paths (`FastHasher`, cached `Decision::digest`, zero-alloc `Replica::observe_state`,
  bitmask `History`/`Custody`, `O((W+R) log (W+R))` `Kv::check`, `Arc` CoW states) and
  split oversized modules (`quepaxa-ffi/src/ops.rs`, `quepaxa/src/replica/content_wake.rs`,
  `quepaxa-sim/src/model/{mod,state,steps}.rs`).

## 0.9.0 — 2026-11-28

Non-voting observer replicas, online adaptive `in_flight_slots` tuning, FFI ABI 0.12
hardening, 4KiB WAN / coalescing / deferred catch-up fixes, full LAN+WAN comparison
benchmarks against etcd and openraft, and synced Verus recovery proofs.

- `quepaxa` (#157, #265, #269): add non-voting observer replicas (`Config::members` + `peers`,
  follow-probe `Poll::Alternate(NodeId)`, local log catch-up, and linearizable reads via
  leader read barriers without voting).
- `quepaxa` (#175, #264, #270): add online adaptive `in_flight_slots` tuner (`PipelineTuner`,
  `Config::tune_in_flight_slots`), paired with active-pipeline lag tolerance, `distress_hold`
  backoff stability, leader slot pacing during upward probes, and propagation `min_rtt` floor
  tracking.
- `quepaxa` (#261, #262, #263, #270): decouple admission and content-store budgets from `W`,
  separate `OutboundClass` (`Control`, `Consensus`, `Bulk`), decouple miss-based leader rotation
  from hedging (#258), defer speculative `CatchUp` on `Body::Data` (`defer_since`), and preserve
  adaptive fetch grace on live decisions.
- `quepaxa-ffi` (#161, #267, #269): audit all `unsafe` C ABI boundaries, catch panics at FFI
  entry points, harden string/slice `mutate_with` input parsing, and bump ABI to `0.12`.
- `verification/verus` (#271): sync `verification/verus/recovery.rs` and `prove.sh` mutation
  checks with `CatchUp` deferral, active-pipeline lag bounds, and `retry_with`.
- `docs` & `examples/kv-tokio` (#266, #268, #270): add lazy outbound peer dialing, coalesce
  initial `hello` + buffered frame flushes, publish full interleaved LAN + 5-region WAN
  benchmarks vs `etcd` and `openraft`, and document zero-RTT read No-Go analysis (#158).

## 0.8.0 — 2026-11-26

Explicit protocol state proved in Verus (entries, disk health, placement, retirement,
recovery), batch IDs instead of batch contents (paper §6.1, on by default), the paper's §7
evaluation reproduced and compared against openraft, and a reference runtime that applies
off the core thread with awaited backpressure.

- `examples/kv-tokio/bench/openraft` (#156): add a standalone `openraft 0.10.1` KV benchmark
  server (isolated from the root workspace) serving the etcd v3 KV gRPC subset on a durable
  group-commit `sync_data()` WAL with pipelined `StreamAppend`, dedicated heartbeat channels,
  Pre-Vote, and follower-to-leader forwarding; extend `examples/kv-tokio/bench/etcd/wan.sh`,
  `lib.sh`, and `summarize-wan.sh` with `openraft`, `openraft-tuned`, and `INTERLEAVE=1`; and
  document the interleaved five-region WAN comparison in `docs/benchmarks.md`.
- `examples/kv-tokio/bench` (#174): complete the paper's §7 evaluation harness with Fig. 8
  (`adversary`: dynamic minority of 2 of 5 WAN replicas delayed 1–500 ms every 5 s in place)
  and Fig. 9 (`hedge-crash`: 5-region WAN leader `SIGKILL` at 15 s at 25k/s across fixed
  hedging delays 50–500 ms plus adaptive control) in `wan.sh`, `summarize-wan.sh`,
  `paper-eval.sh`, and `paper-summarize.sh`, and record three-run results next to §7.4/§7.5
  in `docs/benchmarks.md` and `docs/paper-conformance.md`.
- `quepaxa` (#240): prevent healthy-leader rotations on brief loopback/LAN scheduling
  hiccups and eliminate the lagging-leader egress blast and handover hedge burst:
  - Raise default `Config::hedge_min` from 1 ms to 20 ms so sub-millisecond loopback/tmpfs
    clusters do not shrink δ to ~1 ms (4δ to ~4 ms), where routine 5–15 ms scheduling
    jitter caused constant hedging, false `stepped_aside`, and 8-slot rotations.
  - Skip slots below the highest peer-advertised `commit_index` (`catch_up.ahead()`) in
    `free_slot()` so a lagging replica catching up does not propose batches into already
    decided slots, lose them, and blast `RecordRequest`s across peers.
  - Once miss-based rotation counts 8 consecutive missed slots, route proposals to the
    incoming leader immediately while waiting out `LAG = 64` (top-priority fast path still
    switches at `slot + 64`; planned reconfigurations keep routing to the current leader
    until `epoch_from`). This stops the rotated-out leader from re-proposing across the
    64-slot handover window when draining FIFO peer messages and stops followers from
    forwarding to the outgoing leader and hedging slot by slot.
- `quepaxa` (wire and storage, breaking; #172): agree on batch references instead of
  carrying large forwarded batches through the leader (paper §6.1, enabled by default at
  `Config::inline_batch_bytes = 1024`, validated at least 64, per replica; set to
  `u32::MAX` to keep every chunk inline). A follower
  whose chunk of forwarded application entries exceeds `inline_batch_bytes` broadcasts
  `Data { id, bytes }` directly to every member and sends only a compact `ENTRY_REF` item
  `(origin, incarnation, seq, len, crc32c)` in `Forward`; control entries stay inline.
  Rule R holds back changing record requests until their referenced content is present and
  writes `Record::Data` lazily ahead of `Record::Recorder` in the same persist; rule P
  holds back a proposer's record requests until it holds every reference in its working
  value (fetching adopted content from the reporting recorder first). Missing content is
  fetched from the requester/sender first, then rotated across the origin and the slot's
  members every `retransmit_interval`; `Entries` pages carry referenced content and are
  served up to the *held* prefix (decided, with every reference's content durable), which
  also drives retirement progress; `on_compacted` is guarded by `emitted` so a replica
  blocked on missing content asks for a snapshot when holders compact past `emitted`.
  `Metrics` gains `data_sent`, `fetches`, `fetch_retries`, `fetches_served` and
  `parked_requests`. C (ABI 0.11): `QPX_CONFIG_INLINE_BATCH_BYTES` and matching
  `QPX_METRIC_*` constants. kv-tokio: `--inline-batch-bytes <BYTES>` (metrics appear in
  `STATS`); `run-local.sh` adds `KV_INLINE_BATCH_BYTES`, `wan.sh` adds `SIZE` and
  `INLINE_BATCH_BYTES` and records `STATS` for QuePaxa runs, and `kv-bench --size` works
  with `--protocol etcd`. Phase 3 LAN and WAN A/B benchmarks (`docs/benchmarks.md`)
  confirmed 1.6–2.3× higher large-command throughput over Phase 1 (3.3–4.0× over Phase 0)
  on 1 Gbit/s LAN, 2.1–4.9× lower p99 on 4 KiB WAN (eliminating jitter collapse), and zero
  fetches on 17-byte WAN; `on_forward`, `wake_pending_forwards`, `entries.cut`, and
  `entries.prune` also skip already-committed `Ref` items so a lagging rotated-out leader
  cannot re-propose committed references as deputy work. Durable format version 2 refuses
  version 1 records with `CorruptRecord`.
- `examples/kv-tokio`: a replica answers writes with `Busy` while its own accepted writes
  not yet committed exceed twice what its slots carry at once (`max_batch_bytes ×
  max_in_flight_slots × 2`, 16 MiB by default), instead of queueing up to 65,536 of them
  behind a saturated link (#231). `kv-bench` counts `Busy` as `busy=`, not as an error,
  and backs that connection off (10 ms, doubling to 200 ms); arrivals due meanwhile are
  counted as `shed=`.
- `quepaxa` (behaviour): `retransmit_interval` is now a floor, not a period. An
  unanswered record request is first sent again after it or after twice the smoothed
  first-step round trip (updated both ways by slots never resent, and raised by the time
  since the last copy of a slow resent slot so the floor cannot stay stuck below a
  saturated link), whichever is longer, and each further
  resend of the same step waits twice as long, up to `hedge_max` (or the floor, if
  longer); a new step starts from
  the floor. Resending every 50 ms on a saturated link sent every value again, grew the
  leader's queue past the link and collapsed throughput (#231). Catch-up, read and probe
  retries still repeat at `retransmit_interval`. Recovery from a lost request is slower
  when several copies in a row are lost.
- `quepaxa` (wire, breaking): `Forward` carries a number chosen by the sender, and
  `ForwardAck` lists the numbers of every forward the receiver took since its last
  acknowledgement (acknowledgements still coalesce, at most one per eighth of
  `retransmit_interval`); a forward refused because the leader's queue is full is not
  listed. Part of wire version 2, not yet released.
- `quepaxa` (behaviour): a forward the target has not acknowledged is sent again to the
  same target, with the same number and the entries still waiting on it; the target drops
  entries already committed. The first resend waits twice the smoothed delay from sending a
  forward to its acknowledgement (at least that delay plus the acknowledgement cooldown, and
  `retransmit_interval`), or `hedge_max` before any acknowledgement was seen; each further
  one twice as long, up to `hedge_max`. A forward lost on the wire is so retried instead of
  hedged. New metrics `forward_resends` and `forward_resent_bytes` (#231).
- `quepaxa` (behaviour): a follower whose target acknowledged a forward and has decided a
  slot of its own since hedges the entry 4δ (at most `hedge_max`) after the target's last
  decision, not after the forward: a target still deciding is not hedged around. Hedges
  made while it still decided took about a third of the leader's egress on a saturated
  link. An unacknowledged forward keeps the old rule (4δ after the forward), and every
  entry is hedged at most 4 · `hedge_max` after its forward however busy the target; new
  metric `hedges_at_bound` counts those. A silent target is still suspected after σ; when a
  suspected target speaks again, its delayed reply still updates R (capped at `hedge_max`)
  so a saturated link does not trigger repeated false suspicions (#231).
- `quepaxa` (wire, breaking): `Decided` no longer carries the value, only the slot, the
  priority and the value's key. The receiver takes the value from what it already holds
  under that key (its register for the slot, its proposer there, or its own batch), and
  otherwise asks the sender for the slot with `CatchUp`, again every
  `retransmit_interval` (rotating through the slot's members) until it learns it. The
  leader now sends each slot's value once per peer: with n replicas and a V-byte value,
  its egress per slot drops from (n−1)(174 + 2V) to (n−1)(169 + V) bytes. The wire
  version is 2: peers of older versions reject every message and must all be upgraded
  together.
- `examples/kv-tokio`: snapshots travel on their own connection to each peer, with a
  queue of one, so consensus messages no longer wait behind a whole snapshot. The bulk
  connection is paced: 32 KiB chunks, each followed by a pause as long as it took, so it
  takes at most about half of a saturated link. A 16 MiB snapshot over a 3 MiB/s link
  took 5.4 s and made the receiving follower suspect the live leader and hedge (3 entries
  at 1 ms latency, 22 at 25 ms); it now takes 11.3 s, with no suspicion or hedge. Each
  replica opens two connections to every peer; a snapshot is cut off on a link slower
  than about 16 KiB/s (32 KiB/s before).
- `examples/kv-tokio`: `STATS` reports `EGRESS <id>=<bytes>,..` before `LEADERS`, the
  bytes queued to each peer link. `kv-bench --size BYTES` sets the command size (default
  17). `run-local.sh` takes the command size, a per-replica egress limit (`KV_EGRESS`,
  needs root for tc and nft), ports, CPU pinning and prebuilt binaries from the
  environment (#172).
- `examples/kv-tokio` benchmarks: `bench/paper-eval.sh` reruns the paper's Fig. 6, 7 and
  10 on one host (`docs/benchmarks.md`, "The paper's evaluation", #174). kv-tokio takes
  `--max-in-flight-slots` and `--hedge-min-ms`; `run-local.sh` takes the replica count
  (`KV_NODES`), extra replica flags (`KV_FLAGS`) and the connection count (`KV_CONNS`);
  `wan.sh` gains the `load` (rate sweep) and `ladder` (replicas of different sizes, the
  smallest leading first) scenarios, and `RESULTS_DIR`, `QUEPAXA_FLAGS` and `CONNS`.

## 0.7.0 — 2026-11-13

Leader placement by latency and write load, the paper's §5.3 leader tuning where round
trips cannot decide, and hedging that holds back on a shared disk stall.

- `quepaxa`: `Metrics` gains `suspicions`, `placement_moves` and the `epoch` and
  `leader_position` gauges; `Replica::members` lists the members in force in leader order
  with each one's round trip, last reported commit index and last contact. C (ABI 0.10):
  matching `QPX_METRIC_*` constants and `QPX_CONFIG_PLACEMENT`,
  `QPX_CONFIG_PLACEMENT_SUSTAIN_NS`, `QPX_CONFIG_PLACEMENT_HOLD_NS`. kv-tokio:
  `--placement on`, and `STATS` ends with `LEADERS <ids>`.
- `quepaxa` (wire): leader placement. With `Config::placement` (off by default) on every
  member, members measure round trips to each other while writes flow (two new message
  kinds, `RttProbe` and `RttReply`; peers of older versions reject them) and count
  writes per origin, and the leader moves the lead to the member that gives writers the
  lowest commit latency once it keeps a 20% gain for `placement_sustain` (3 minutes)
  and no order change happened within `placement_hold` (10 minutes); the gain must also
  exceed 5 ms a write, so round trips within a datacenter never move it. Round trips
  cannot see a leader slowed by its CPU or disk, so members also report the writers' tail
  commit latency under each leader, and the members the round trips cannot tell apart
  are each led for a sustained period once (again after eight holds); the fastest then
  leads if the leader is slower by three standard errors and a tenth. This is the paper's
  §5.3 tuning restricted to members the round trips rank alike: the paper's version,
  exploring every member, was slower in every scenario measured. A membership change
  without a leader order puts the staying members in order of their cost.
- `quepaxa`: `Replica::propose_leader_order` changes only the leader order of the members
  in force; kv-tokio exposes it as `LEADERS <ids>`. In C,
  `qpx_propose_reconfiguration` with the current members and a new order does the same.
- `quepaxa` (breaking, wire and storage): a membership change carries the generation of
  the leader orders it was computed from (changes applied plus rotations counted), and
  every replica ignores one whose generation is out of date. Before, a change decided
  after another took effect could undo it. The ignored change's proposer gets
  `Dropped { reason: Superseded }` (C: `QPX_DROP_SUPERSEDED`, ABI 0.9) instead of
  `Committed`; one resolved by a snapshot gets `Unresolved` (`QPX_DROP_UNRESOLVED`).
  Snapshots no longer keep every change's id; older snapshots are rejected.
- `quepaxa`: hedging around a shared disk stall. While every disk seems stuck (this
  replica's disk has completed no write for δ while one is in flight, and nobody has
  decided a slot since), a follower holds its hedges instead of contending with the
  leader once the disks resume; a disk that keeps completing writes is slow, not stuck.
  A follower that lost a slot to the leader's own value hands its entries back to the
  leader when the leader has decided since, instead of proposing them against it. In the
  simulator a shared slowdown's slowest write stays under 260 ms (was up to 537 ms).
- `quepaxa`: at a leader handover the old leader stops at the first slot the new leader
  leads and hands its waiting entries on, instead of proposing them in the new leader's
  slots, where miss-based rotation counted them against it.
- `quepaxa`: the commit path is within 3% (one member) and 6% (three members) of 0.6.0's,
  measured on the same machine, after placement and handover had made it 17-22% slower: a
  replica no longer searches the window for a free slot on every input when nothing waits
  to be proposed.

## 0.6.0 — 2026-11-06

Recovery from a degraded leader, measured against etcd v3.7.2 on three and five members and
across five emulated regions ([docs/benchmarks.md](docs/benchmarks.md#against-etcd)).

- `quepaxa` (breaking, wire): losing the leader across regions stalls the other regions
  about one commit latency instead of several hedge delays (`Config::silent_leader_takeover`,
  on by default). A follower whose leader says nothing at all for about a commit latency
  after a forward suspects it, hands everything to the next member of the leader order,
  which proposes it, and takes over the leader's unfinished slots as soon. In the
  five-region benchmark the stall falls from 3.2 s to 0.7-0.9 s and p99 after the loss
  from 7-8 s to about 1 s. A new message kind, `ForwardAck` (sent at once, before any
  write, at most once per eighth of `retransmit_interval` per follower), keeps a leader
  stalled on its disk from looking silent; peers of older versions reject it. A forward
  that arrives during the cooldown is acknowledged when it expires, even while
  persistence is stalled. Silence is judged per member, from a forward to that member,
  against how fast it answers.
- `quepaxa`: a follower no longer hedges around a leader that is slow but still deciding
  slots: an entry it forwarded is proposed here after four hedge delays (at most
  `hedge_max`) instead of one once the leader decided a slot itself since the forward, and
  hedges around a talking leader run one slot at a time. In the simulator, a shared disk
  that suddenly slows from 2 to 40 ms per write set off about 400 hedges and writes up to
  210-410 ms; now none, and at most 79-113 ms. In Docker's slow-disk case the median
  longest gap fell from 357 to 56 ms.
- `quepaxa`: a replica whose disk is stuck steps aside, if others hand it their entries
  (the leader or a deputy): once one of its writes has waited four hedge delays (at most
  `hedge_max`, at least four usual write times) while another replica decided a slot, it
  hands its pending entries to the next member of the leader order and stops
  acknowledging forwards, until its disk catches up. Not when no other replica decides
  either (one shared disk). With the leader's disk capped at 1 IOPS for 15 s, writes from
  its own clients reach p99 12-18 ms instead of 43-47 ms; etcd fails tens of thousands of
  requests in the same case. Counted in `Metrics::stepped_aside`.
- `quepaxa`: reads use a separate proposal-id range, keeping logged request ids contiguous
  so deduplication state no longer grows with every write after a read. `ProposalId` stays
  opaque and unique per incarnation; interleaved reads and writes are not ordered by id.
  Exhausting either range returns the new `Error::RequestIdExhausted` (restart from
  durable records). Wire and durable encodings are unchanged; existing dedup windows are
  kept until normal incarnation eviction.
- `quepaxa-ffi` (breaking): ABI 0.8 adds `QPX_ERR_REQUEST_ID_EXHAUSTED` and
  `QPX_METRIC_STEPPED_ASIDE`. Request ids remain `uint64_t`; read ids now use its high bit.
  Function signatures and output layouts are unchanged.
- `examples/kv-tokio`: client results are matched only to entries of the current
  `Replica::incarnation()`, so a delayed pre-restart request sharing an id, payload and slot
  with a new one can no longer answer it with the old result.
- `examples/kv-tokio`: a peer connection is redialed, with backoff capped at 1 s, when a
  connect takes over 2 s or the socket takes over 2 s to accept one 64 KiB chunk of a frame,
  so a large snapshot is cut off only on a link slower than about 32 KiB/s. A replica cut off by a
  partition rejoined about 11 s after the heal (TCP's own retransmission backoff); it now
  rejoins in about 0.6 s.
- `examples/kv-tokio`: `max_outstanding_proposals` is 65,536, so a brief CPU stall queues
  requests instead of failing them with `Busy`.
- `examples/kv-tokio` benchmarks: `bench/etcd/wan.sh` compares QuePaxa and etcd across
  five emulated regions; `run.sh` takes `NODES=5` and a `stuck-disk` scenario with clients
  on every member, and local artifacts no longer invalidate the comparison image.
- Verification: the simulator stalls or slows chosen replicas' disks
  (`tests/disk_faults.rs`) and loses a leader across regions (`tests/leader_loss.rs`); five
  new seeded-bug canaries guard silence detection, the busy-leader hedge wait and stepping
  aside.

## 0.5.0 — 2026-10-31

- `quepaxa` (breaking): linearizable reads no longer go through the log. `read_barrier` asks a
  majority of every member set from the decided prefix on for their high-water mark and
  is ready once the replica applied every slot below the largest one: one round trip, no
  consensus slot, no write. `read_barrier` and `ReadReady` keep their shape (the slot is the
  last one applied); reads still count against `max_outstanding_proposals` and are dropped
  on fence. Two message kinds join the wire format (`ReadQuery`, `ReadReply`); peers of
  older versions reject them. Modelled in `verification/tla/Reads.tla`, proved for fixed
  membership in `ReadsProof.tla` (ADR 0003).
- `quepaxa`: the hedge delay no longer feeds on itself. It learned from every own entry's
  commit latency, hedged ones included, whose latency contains the delay itself: once the
  leader slowed, each hedge raised the delay for the next, up to `hedge_max` in about a
  second (seen as a 1.1 s stall with a distant leader). It now learns only from entries
  that were not hedged, and is four times their smoothed latency instead of twice, so a
  healthy leader's ordinary tail no longer triggers hedges.
- `examples/kv-tokio`: serves etcd v3's KV gRPC API (`--etcd ADDR`: `Range`, `Put`,
  `DeleteRange`, single-level `Txn`) from the same replica and state as the line protocol,
  so etcd's clients and its `benchmark` tool drive it; anything outside that subset (past
  revisions, sorting, leases, nested or duplicate-key transactions, compaction) is refused
  with an explicit status. The store keeps etcd's revisions (store revision, per-key create
  and mod revision, version). Log entries and snapshots change format; existing data
  directories must be recreated. Adds tonic 0.14, prost 0.14 and protox 0.10 (64 crates
  in `Cargo.lock`, all checked by `cargo deny`), for the example only.
- `examples/kv-tokio`: `kv-bench --protocol etcd` drives etcd's API open loop and reports
  latency over time, the longest gap and degraded time after a fault; `bench/etcd/run.sh`
  compares a QuePaxa cluster with etcd v3.7.2 in Docker under steady load and four leader
  faults. Results: [docs/benchmarks.md](docs/benchmarks.md#against-etcd).
- `quepaxa`: a follower whose hedged batch loses its slot forwards the entries to the current
  leader again (hedging them anew if it stays silent) instead of proposing them slot after
  slot against a live leader, where they could wait seconds for a random win. Seen after a
  leader fault: the new leader filled every slot while a follower's hedged writes waited
  up to 10 s.
- Verification: a Verus proof that the durability gate never lets a send or effect overtake
  the writes it depends on and that its persists carry exactly the records written, for
  every sequence of calls the replica makes, on a port of `gate.rs` (`verification/verus/`);
  five seeded bugs must fail it. Run nightly.
- Verification: a Verus proof that commit-time deduplication applies each entry at most once,
  incarnation eviction included, on a port of `dedup.rs`; four seeded bugs must fail it.
- Verification: a Verus proof of the window rule in the leader schedule's code: feeding a
  decided slot never changes the order of a slot within `LAG` of it (a port of
  `schedule.rs`; three seeded bugs must fail it).
- `quepaxa`: a snapshot whose leader schedule could not result from the slots it covers is
  rejected (`InvalidCoreState`, or a corrupt record on restart); such a schedule let a
  membership change replace members inside the window. A durable decision beyond the last
  valid slot is now a corrupt record on restart, as it already was over the network.
- `quepaxa`: a batch or snapshot carrying the entry id `u64::MAX` is rejected as corrupt;
  a member sending one could otherwise wrap a dedup watermark and re-apply entries.
- Verification: VERIFICATION.md maps each TLA+ action to the Rust code it stands for and
  what the model leaves out; `prove.sh` refuses to run if a module stating a theorem is
  not in its list.
- Verification: TLAPS proofs of the membership model's window rule (every replica that
  may drive a slot computes its true members) and of retirement (no decided slot is lost),
  for any number of replicas, slots, members and changes. Assumed: a replica a change
  adds back keeps running until it applied the change (the guide's rule), and no change
  names a replica that shut down (restarting a re-added replica is not covered).
- Guide (membership): during a change the cluster tolerates losing a minority of the old
  members and of the new ones, not of the new ones alone, until a majority of the new
  members durably hold the old slots.
- Verification: a TLAPS proof that the one-slot protocol model (`QuePaxa.tla`) never decides
  two values, for any number of recorders and proposers and every step bound
  (`verification/tla/prove.sh`, nightly). See VERIFICATION.md for what it covers.

## 0.4.0 — 2026-10-24

- `quepaxa` (breaking): only the current durable and snapshot formats are read. Recorder
  records of kind 2 and core states of versions 2 and 3 are rejected (`CorruptRecord`,
  `InvalidCoreState`) instead of converted; before 1.0 a replica whose storage predates a
  format change rejoins as a new replica (new id, empty storage).
- `quepaxa-ffi` (breaking, ABI 0.7): no configuration or metrics struct is part of the ABI
  any more. `qpx_config` is an opaque object: `qpx_config_new(cluster_id, id, members,
  n, seed, &cfg)`, `qpx_config_set(cfg, QPX_CONFIG_*, value)`,
  `qpx_config_set_leader_order`, `qpx_config_free`; `qpx_replica_new` copies it. Metrics
  are read one at a time with `qpx_metric(h, QPX_METRIC_*, &value)`. An unknown option or
  metric is an explicit `QPX_ERR_INVALID_ARGUMENT`, so new ones never change a layout.
  Removed: the `qpx_config`/`qpx_metrics` structs, `struct_size`, `qpx_config_init`,
  `qpx_get_metrics`.
- `examples/kv-tokio`: tokio 1.53.3 (RUSTSEC-2026-0386; `AsyncFd`, which kv-tokio does not use).

## 0.3.4 — 2026-10-23

- `quepaxa`: a decided membership change takes effect without traffic: while it is
  pending, the slots before it are taken over like stalled slots (the leader first, after
  a hedge delay; the others if it is down) and filled with empty batches. Before, in a quiet
  cluster the change never took effect, and a replica it removed probed forever without
  reporting `Retired`.
- `quepaxa`: `Retired` is decided once everything learned with the retirement barrier is
  applied, so a catch-up page or snapshot that also adds the replica back no longer
  produces `Retired` and the re-adding `Reconfigured` in the same call.
- `quepaxa`: a restarted single-member cluster has no catch-up timer (it had one forever,
  with nobody to ask).
- `quepaxa`: after a restart a replica keeps asking where the log is until a majority of
  the members answered (the members as of what it has learned, so a page that takes it
  into a new epoch needs that epoch's members); one answer from a peer as far behind as
  itself used to end it, and in a quiet cluster it then never caught up.
- `quepaxa`: a snapshot covering a local batch that was decided but not yet applied
  releases it (it stayed in memory forever).
- Guide (snapshots): restoring after a crash applies only the re-emitted slots after the
  snapshot's `through`; the example applied all of them, so a crash between storing a
  snapshot and its checkpoint becoming durable applied some operations twice.
- `examples/kv-tokio`: log frames and snapshots carry checksums. On restart only
  a torn tail is truncated; a damaged length field or record before it stops the restart
  instead of silently cutting acknowledged records. The data directory and its parents are
  synced on every start. The on-disk format changed: start from an empty data directory.
- `examples/kv-tokio`: bounded resources under misbehaving inputs. A client
  connection holds about 1024 unanswered requests and 1 MiB per line; a disk that falls
  more than 64 MiB behind stalls the event loop instead of buffering; a replica id listed
  twice in `--members`/`--peers` is rejected; peer reconnects back off up to 5 s; `kv-bench`
  no longer waits forever on a stalled server.

## 0.3.3 — 2026-10-20

- `quepaxa`: `Action::Retired` is reported only after a read barrier of the replica's own
  commits and shows no later change added it back (an internal barrier, never reported as
  `ReadReady`). Before, a replica added back by a change decided after the new members
  answered its progress probes could still report `Retired`; runtimes no longer need their
  own barrier for this. `Retired` now comes one committed slot later than in 0.3.2. A
  change decided after the barrier remains the operator's to handle.
- `quepaxa`: after a restart, a replica asks every known replica where the log is (sent
  with the incarnation's persist, and again on the retransmit timer until one answers).
  A replica that was down for its own removal, restarted into a quiet cluster, never
  learned of it and so never reported `Retired`.
- `quepaxa`: requests (to record, to catch up, forwarded entries) are served for any
  replica of the cluster, not only those of a known epoch, so a joiner removed again can
  still retire after a further change pruned every epoch that listed it. Replies and
  decisions from unknown replicas are still rejected.
- Guide: once any replica removed by a change reports `Retired`, every replica that
  change removed may shut down (unless added back), which covers one that is down for
  good or whose known peers were all replaced.
- `examples/kv-tokio`: membership changes. `--peers` lists replicas that may join later,
  the client command `RECONFIGURE <ids> [LEADERS <ids>]` proposes a change (only naming
  replicas with an address), and a removed replica exits with status 0 once it reports
  `Retired`; a process-level test replaces a member.
- Verification: Kani proves the recorder invariants for every register state; a TLA+
  model of membership, durability and retirement is checked exhaustively; logs of the
  real proposer and recorders are validated against the TLA+ spec.

## 0.3.2 — 2026-10-16

- `quepaxa`: `Action::Retired { epoch }` tells a replica removed by a membership change
  when it may shut down: once a majority of the new members durably know every slot of
  the old epoch. Shutting down as soon as it had applied the old epoch, as the docs said,
  stalled the cluster for good when a majority of the old members left before the new
  ones learned those slots (found by the nightly simulator, seed 1534). Keep removed
  replicas running until they report `Retired`.
- `quepaxa`: catch-up replies are sent once the decisions they report are durable, and
  even when empty (no wire change).
- `quepaxa-ffi` (ABI 0.6): `QPX_ACTION_RETIRED` (epoch in `id`).
- Upgrading: `Retired` relies on catch-up replies from the new members, which older
  versions send before their decisions are durable. Upgrade every replica before you rely
  on it to remove one.
- crates.io and docs.rs: clearer descriptions, keywords and categories; the README has an
  install section, a runnable quick start (tested as a doctest), a comparison with Raft
  and Multi-Paxos, and tables of guide chapters and examples.
- Verification: the nightly simulation runs its 100k seeds per scenario across 8 machines
  (it never finished within its time limit before), mutation testing caps each test
  process's memory, and a new canary plants the old retirement rule.

## 0.3.1 — 2026-10-16

- Documentation: a `quepaxa::guide` in seven chapters (driving the replica, durability and
  restart, snapshots, linearizable reads, membership and leaders, tuning, how the protocol
  works), every public method documented with its errors, runnable examples
  (`cargo run -p quepaxa --example cluster | restart | membership`), and C-specific docs
  for `quepaxa-ffi`. CI builds the docs with warnings denied and runs the examples.
- `quepaxa`: `Config::max_batch_bytes` must be at least 64 (smaller values are
  `InvalidConfig`, `QPX_ERR_INVALID_CONFIG` in C), so a read barrier always fits a batch.
  Smaller values could not carry any entry before.
- `quepaxa`: `Commit` is emitted as soon as a slot is decided, without waiting for its
  local `Decided` record (a decision is durable at a majority of recorders); on disk this
  takes one fsync off every replica's commit path.
- `examples/kv-tokio`: persists are written on their own thread (group commit while the
  event loop keeps running); `run-local.sh` keeps data on disk (it used tmpfs, which made
  the published end-to-end latencies fsync-free). On the reference VM's disk, p50 went
  from 11.6 ms to 5.9 ms at 5k ops/s.

## 0.3.0 — 2026-10-14

### Upgrading from 0.2

- Upgrade replicas one at a time; data directories written by 0.2 are read as they are.
  While any replica still runs 0.2: do **not** propose membership changes (0.2 cannot
  decode them and would keep the old majorities), and expect a lagging 0.2 replica to be
  unable to install a snapshot from a 0.3 peer (`core_state` version 4).
- There is no downgrade: 0.2 cannot read the records and `core_state` 0.3 writes. Never
  restart a replica identity with an empty data directory (it would reuse its incarnation
  and leader reservation); restore a pre-upgrade backup instead, or add a new replica.
- An existing cluster keeps its by-id leader order: a custom `leader_order` applies only
  to a new cluster (or arrives with a membership change), because a replica refuses state
  built under another order.
- C ABI 0.5: `qpx_config` grew at the end (`leader_order`); callers built against 0.3 or
  0.4 keep working with the defaults. A new action kind (`QPX_ACTION_RECONFIGURED`)
  appears only if the cluster changes membership.
- `Config` no longer requires `id` to be a member (a joining replica), but rejects empty
  `members` and more than 1024.

### Added

- **Membership reconfiguration** — `Replica::propose_reconfiguration` changes the members
  (and preferred leaders) of a running cluster; a change decided in slot `s` takes effect
  at `s + 64` (`Action::Reconfigured`), one at a time. Joining replicas run with the
  original `Config` and catch up during the window. C ABI 0.5:
  `qpx_propose_reconfiguration`, `QPX_ACTION_RECONFIGURED` with `qpx_action_member`,
  `QPX_ERR_RECONFIGURATION_PENDING`. Design: `docs/design/reconfiguration.md`.
- `Config::leader_order` (C ABI 0.4: `qpx_config.leader_order`): the preferred leaders,
  first to last; on a simulated WAN the leader's placement alone changes client latency
  about 2x. A custom order is mixed into the wire cluster identity and recorded in
  `core_state`, so differently configured members ignore each other and a replica refuses
  state built under another order.
- `examples/kv-tokio`: `--leader-order`; a `STATS` command, printed by `kv-bench`.

### Performance

- Recorder records store a value repeated across `first`/`agg`/`prev_agg` once (about 30%
  fewer bytes persisted on the fast path); CRC-32C uses slicing-by-8.
- `examples/kv-tokio`: batched peer and client I/O, snapshots shared by shard and written
  off the event loop, mimalloc. Saturation near 200k ops/s instead of 100k on the
  reference VM; 100k/s p90 0.9 ms instead of 31 ms (`docs/benchmarks.md`).

### Fixed

- A replica far behind asks for a newer snapshot at once if peers compacted past the one
  it just installed (it waited `hedge_max`).
- kv-tokio writes nothing more after a failed checkpoint, and never serves or keeps an
  older snapshot than one it already saved.
- Docs: `Committed` after a snapshot install reports the snapshot's slot;
  `install_snapshot` requires the application snapshot to be durable before the checkpoint
  persist runs; `retransmit_interval` and `hedge_max` guidance for WANs.

### Verification

- Seeded-bug canaries on every PR (12), the durability gate tested on its own, one
  client-history oracle for the simulator and the model checker, a mutation-testing
  ratchet, WAN placement and membership-change simulations (`VERIFICATION.md`).

## 0.2.0 — 2026-10-13

First real release (0.1.0 was an unrelated name placeholder and will be yanked).

- `quepaxa`: sans-IO `no_std` QuePaxa replica — leader fast path, randomized leaderless
  rounds, forwarding and adaptive hedging, deterministic leader rotation, batching and
  pipelining, structural persist-before-send durability with crash-restart recovery,
  bulk catch-up, read barriers, commit-time dedup, compaction with checkpoints and
  snapshot installation.
- `quepaxa-ffi`: C ABI 0.3 with a committed header.
- `examples/kv-tokio`: reference runtime and `kv-bench` load generator.
