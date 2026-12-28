# CLI and API reference

This reference summarizes the four public surfaces of `quepaxa` (`1.0.0-rc.3`): the Rust core
crate, the multi-group coordinator, the frozen C ABI 2.0, and the reference `kv-tokio`
runtime and tooling scripts.

For full Rustdoc signatures, see [docs.rs/quepaxa](https://docs.rs/quepaxa),
[docs.rs/quepaxa-multi](https://docs.rs/quepaxa-multi), and
[docs.rs/quepaxa-ffi](https://docs.rs/quepaxa-ffi).

## 1. Rust core (`quepaxa`)

`quepaxa` is a `#![no_std]` (`alloc`) sans-IO state machine depending only on `bytes`.

### Lifecycle and configuration

| API | Purpose |
|---|---|
| `Config::new(cluster_id, node_id, members, seed)` | Build replica config with 16-byte cluster id, member list, and a fresh 32-byte OS CSPRNG seed per start |
| `Config::leader_order` | Set preferred proposer order (index 0 leads in step 4) |
| `Config::inline_batch_bytes` | Threshold above which batches travel as out-of-line `DataId` references |
| `Replica::bootstrap(cfg, now)` | Initialize genesis state on empty durable storage (refuses non-empty storage) |
| `Replica::new(cfg, records, now)` | Recover an existing replica from durable records in write order (refuses empty storage) |

### Driving loop

Every mutating call (`propose`, `read_barrier`, `propose_reconfiguration`,
`propose_leader_order`, `handle`, `handle_timeout`, `compact`, `install_snapshot`) must be
followed by draining `poll_actions(&mut buf)` until empty before the next mutating call.

| Method | Purpose |
|---|---|
| `propose(now, payload)` | Submit an opaque entry batch; any replica may accept writes |
| `read_barrier(now)` | Request a clock-free 1-round linearizable read barrier |
| `propose_reconfiguration(now, members, leader_order)` | Commit a membership change that takes effect 64 slots after decision |
| `propose_leader_order(now, leader_order)` | Update preferred leader ordering without changing membership |
| `handle(now, Input)` | Feed incoming network frames, `Input::Persisted(id)`, or `Input::StorageFailed` |
| `handle_timeout(now)` | Advance resend, hedge, probe, and retirement timers |
| `poll_actions(&mut Vec<Action>)` | Drain ordered `Persist`, `Send`, `Commit`, `ReadReady`, `Reconfigured`, `SnapshotNeeded`, and `Retired` actions |
| `core_state()` / `compact(...)` / `install_snapshot(...)` | Snapshot core consensus state, compact the durable log, or install a peer snapshot |
| `metrics()` | Inspect counters (`slots_decided`, `fast_path_decisions`, `retransmits`, drops, etc.) |

## 2. Multi-group coordinator (`quepaxa-multi`)

`MultiShard` manages multiple `quepaxa::Replica` instances on one single-owner thread.

| Type or method | Purpose |
|---|---|
| `MultiShardConfig::new(shard_id, max_groups)` | Configure shard identity and capacity |
| `MultiShard::new(config)` | Create a lock-free single-owner shard coordinator |
| `GroupId(u64)` | 64-bit group identifier encoded in `cluster_id[0..8]` for zero-copy routing |
| `GroupSpec::new(gid, cfg)` | Specification for registering a consensus group |
| `GroupPriority` | Prioritizes outbound consensus/control queues for latency-sensitive groups |
| `create_group(now, spec)` | Register a new group on the shard |
| `propose(now, gid, payload)` | Propose an entry into the target group |
| `handle_persisted(now, batch_id)` | Acknowledge a coalesced `PersistBatch` in strict per-group FIFO order |
| `MultiAction::Persist(PersistBatch)` | Cross-group durable write batch for a shared WAL |
| `OutboundBatch` | Priority-ordered outbound network frames (`Control`, `Consensus`, `Bulk`, `Snapshot`) |
| `SnapshotBudget` | Bounds concurrent snapshot transfers and inflight bytes across groups |

Online shard Split and Merge lifecycles emit deterministic apply-site transitions and report
`SplitAborted` if a group is fenced or removed while preparing. See
[`crates/quepaxa-multi/docs/driving.md`](../crates/quepaxa-multi/docs/driving.md),
[`crates/quepaxa-multi/docs/snapshots.md`](../crates/quepaxa-multi/docs/snapshots.md), and
[`crates/quepaxa-multi/docs/lifecycle.md`](../crates/quepaxa-multi/docs/lifecycle.md).

## 3. C ABI 2.0 (`quepaxa-ffi`)

The C header lives at [`crates/quepaxa-ffi/include/quepaxa.h`](../crates/quepaxa-ffi/include/quepaxa.h)
and exports `qpx_*` symbols for C, C++, Go, Swift, Kotlin/JNI, and Python bindings.

| Group | Key symbols |
|---|---|
| Version and errors | `qpx_abi_version`, `qpx_status_str`, `qpx_last_error` |
| Config | `qpx_config_new`, `qpx_config_set`, `qpx_config_set_leader_order`, `qpx_config_free` |
| Lifecycle and poll | `qpx_replica_bootstrap`, `qpx_replica_new`, `qpx_replica_free`, `qpx_poll`, `qpx_action_record` |
| Operations | `qpx_propose`, `qpx_propose_reconfiguration`, `qpx_propose_leader_order`, `qpx_read_barrier`, `qpx_handle_timeout`, `qpx_persisted` |
| Snapshots | `qpx_core_state`, `qpx_compact`, `qpx_can_install_snapshot`, `qpx_install_snapshot`, `qpx_recover_new_cluster` |
| Queries | `qpx_commit_index`, `qpx_metric`, `qpx_incarnation`, `qpx_emitted_index`, `qpx_wire_cluster_id` |

Important C ABI contracts:

- Borrowed `qpx_bytes` pointers stay valid only until the next `qpx_poll`, any mutating call,
  or `qpx_replica_free`.
- After every mutating call, drain `qpx_poll` until `QPX_EMPTY` (`QPX_ERR_NOT_DRAINED`
  otherwise).
- Every `qpx_replica` start requires a fresh 32-byte CSPRNG seed.
- Calls on a single `qpx_replica` handle must not overlap; panics return `QPX_ERR_PANIC` and
  poison the handle (`QPX_ERR_POISONED`).
- Prebuilt archives are published on [GitHub Releases](https://github.com/dyxushuai/quepaxa/releases)
  for Linux (`x86_64`, `aarch64`), macOS (`x86_64`, `arm64`), Windows (`x64`, `arm64`),
  Android (`jniLibs` with 16 KB page alignment), and iOS (`XCFramework`).

## 4. Reference runtime (`examples/kv-tokio`) and scripts

`examples/kv-tokio` is a runnable reference key-value store (`publish = false`).

### Key CLI flags

| Flag | Description |
|---|---|
| `--id <u32>` | Local replica `NodeId` |
| `--members <list>` | Comma-separated `id=host:port` cluster peers |
| `--client <addr>` | TCP line-protocol listen address |
| `--etcd <addr>` | Optional etcd v3 KV gRPC listen address (single-group mode) |
| `--data <dir>` | Durable WAL and snapshot directory |
| `--bootstrap` | Initialize genesis state on an empty `--data` directory (omit on restarts) |
| `--shards <n>` / `--groups <n>` | Enable multi-group sharded mode via `quepaxa-multi` |
| `--admin-listen <addr>` | Dedicated private/loopback listener for admin commands |
| `--admin-token <secret>` | Shared secret required for `AUTH` before admin commands |
| `--transport quic` | Use stream-isolated QUIC instead of TCP (requires mTLS) |
| `--tls-ca` / `--tls-cert` / `--tls-key` | Mutual TLS PKI paths (leaf cert URI SAN `urn:quepaxa:node:<id>`) |

Optional Cargo features on `kv-tokio`:

- `io-uring`: Linux `io_uring` WAL backend with automatic vectored fallback.
- `shuttle`: Deterministic thread-schedule exploration for concurrency tests.
- `insecure-dev-tls`: Development-only `--tls-self-signed` PKI (do not use in production).

### TCP line commands

| Command | Scope | Description |
|---|---|---|
| `PUT <k> <v>` | Data | Linearizable write (`@<gid> PUT <k> <v>` in multi-group mode) |
| `GET <k>` | Data | Linearizable read via quorum barrier |
| `STALE <k>` | Data | Local possibly-stale read without quorum round |
| `STATS` | Data | Node and consensus counters |
| `AUTH <secret>` | Admin | Authenticate admin session when `--admin-token` is set |
| `RECONFIGURE ...` | Admin | Propose membership change |
| `LEADERS ...` | Admin | Propose leader order change |
| `SPLIT <parent> <child> <key> <ids>` | Admin | Online shard split (multi-group mode) |
| `MERGE <source> <target>` | Admin | Online shard merge (multi-group mode) |

### Repository scripts

| Command | Purpose |
|---|---|
| `./scripts/check.sh` | Fast PR gate: runs `lint`, `test`, `no-std`, and `deny` |
| `./scripts/check.sh lint` | `rustfmt`, `clippy` (workspace, model, standalone, shuttle, io-uring), `rustdoc -D warnings`, canary patch checks |
| `./scripts/check.sh test` | `cargo nextest`, doctests, examples (`cluster`, `restart`, `membership`), `quepaxa-sim` (`sim` profile), Shuttle tests |
| `./scripts/check.sh no-std` | Build `quepaxa` and `quepaxa-multi` for `thumbv7em-none-eabihf` |
| `./scripts/check.sh deny` | Run `cargo deny check` |
| `./scripts/heavy <cmd>` | Run heavy benchmarks, simulations, or proofs under an exclusive `flock` |
| `python3 scripts/build_llms_txt.py --write` | Regenerate `llms-full.txt`, `site/llms.txt`, and `site/llms-full.txt` |
| `python3 scripts/build_llms_txt.py --check` | Validate LLMEO bundles, links, metadata, JSON-LD, sitemap, robots, PNG dimensions, and ASCII dash policy |
