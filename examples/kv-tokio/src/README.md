# src

## Overview
Core implementation of `kv-tokio`, the reference runtime for `quepaxa` and `quepaxa-multi`, providing single-group and sharded multi-group consensus loops, group-commit WAL/disk persistence, sharded copy-on-write KV state with snapshots, line and etcd v3 gRPC front ends, and quantitative redline benchmarks.

## Interface
- `main`: `kv-tokio` CLI (`--id`, `--members`, `--peers`, `--client`, `--etcd`, `--data`, `--snapshot-every`, `--leader-order`, `--retransmit-ms`, `--hedge-min-ms`, `--hedge-max-ms`, `--placement`, `--placement-periods`, `--max-in-flight-slots`, `--tune-in-flight-slots`, `--inline-batch-bytes`, `--admission-bytes`, `--follow-ms`, `--transport`, `--tls-ca`, `--tls-cert`, `--tls-key`, `--tls-self-signed`, `--shards`, `--groups`, `--io-uring`, and `redline` subcommand) `[main.rs:main]`.
- `node`: `Ev`, `admission_bytes`, and `Node` (`new`, `admit_up_to`, `restore`, `run`) driving single-group `Replica` `[node.rs:Node]`, `[node.rs:admission_bytes]`.
- `apply`: `QUEUE` (64), `Job`, and `Applier` (`new`, `run`, `handle`) applying committed slots in FIFO order on a dedicated thread `[apply.rs:Applier]`.
- `multi_apply`: `MultiApplier` (`new`, `register_group`, `register_fresh_group`, `seal_recovered_incarnations`, `remove_group`, `contains_group`, `on_proposed`, `on_commit`, `on_committed`, `on_dropped`, `read`, `install_snapshot`, `encode_group_snapshot`, `split_kv`, `export_entries`, `import_entries`, `counts`) `[multi_apply.rs:MultiApplier]`.
- `client`: `Cmd`, `Reply`, `Failure`, `line`, `Pending` (`has_writes`, `write`, `applied`, `committed`, `dropped`), `MAX_LINE` (1 MiB), `MAX_PIPELINE` (1024), `parse_cmd`, and `serve_line` `[client.rs:Cmd]`, `[client.rs:Pending]`, `[client.rs:serve_line]`.
- `grpc`: `EtcdKv` (`new`, `Kv` impl) and re-exported `KvServer` serving etcd v3 `Range`, `Put`, `DeleteRange`, and single-level `Txn` `[grpc.rs:EtcdKv]`.
- `kv`: `Entry`, `in_range`, and `Kv` (`revision`, `next_revision`, `snapshot`, `get`, `put`, `delete`, `range`, `len`, `iter`, `restore`) backed by 256 FNV-1a shards with copy-on-write overlays `[kv.rs:Kv]`.
- `ops`: `RangeReq` (`key`), `Target`, `Cmp`, `Compare`, `Request` (`encode`, `decode`), `Kvs`, `Response`, `Applied`, `read`, and `apply` `[ops.rs:Request]`, `[ops.rs:RangeReq::key]`, `[ops.rs:apply]`.
- `pb`: Generated `mvccpb` and `etcdserverpb` protobuf modules `[pb.rs:etcdserverpb]`.
- `persist`: `MAX_UNWRITTEN`, `PersistOutcome`, and `Persister` (`new`, `start`, `queue`, `should_flush_early`, `flush`, `drain_outcomes`, `fence_last_id`) `[persist.rs:Persister]`.
- `storage`: `Snapshot`, `Disk`, `SnapshotWriter`, `Log`, `encode_snapshot`, and `decode_snapshot` `[storage.rs:Disk]`, `[storage.rs:Log]`.
- `redline`: `run_cli` implementing `idle-groups`, `wal-scaling`, and `snapshot-isolation` benchmarks `[redline.rs:run_cli]`.
- `sync`: `Arc`, `Condvar`, `Mutex`, `MutexGuard`, `mpsc`, `thread` switched between `std` and `shuttle` via the `shuttle` feature `[sync.rs]`.
- bin: [./bin/README.md](./bin/README.md) - `multi-bench` and `kv-bench` benchmark binaries.
- multi_node: [./multi_node/README.md](./multi_node/README.md) - Sharded multi-group runtime, `WalEngine` integration, and snapshot coordinator.
- node: [./node/README.md](./node/README.md) - Single-group `Inbox` and `Snapshots` submodules.
- peer_io: [./peer_io/README.md](./peer_io/README.md) - TCP/mTLS/QUIC peer framing, QoS queues, and zero-copy shard routing.
- wal: [./wal/README.md](./wal/README.md) - Shared segmented group-commit WAL (`WalEngine`, `WalWriter`, `io_uring`/vectored backends).

## Invariants
- Single-group `Node` owns `Replica` exclusively on its event-loop thread and dispatches KV jobs in one FIFO queue (`apply::QUEUE = 64`) to `Applier`, while `MultiApplier` is exclusively owned per shard with zero cross-shard locks `[node.rs:Node::run]`, `[apply.rs:Applier]`, `[multi_apply.rs:MultiApplier]`.
- `main.rs` sets `content_cache_bytes = admit.saturating_mul(2).max(min_cache).min(u64::from(u32::MAX)) as u32` (so `>= max(2 * admit, 2 * max_batch_bytes * max_in_flight_slots)` up to the `u32::MAX` cap); `Node::on_client` sheds writes with `Error::Busy` when `admitted_bytes + size > admit` while `admitted` is non-empty `[main.rs:main]`, `[node.rs:Node::on_client]`.
- `Kv::snapshot` folds unshared overlays and copies only `Arc` shard bases, routing concurrent mutations into `Shard::overlay`; `Node::restore` refuses startup on corrupt `snapshot.bin` or mismatched `Replica` log state `[kv.rs:Kv::snapshot]`, `[node.rs:Node::restore]`.
- `Request::decode` rejects nested `Txn`s, `ops::apply` advances `revision` at most once per mutating request, and `grpc::EtcdKv` rejects past revisions, sorting, revision filters, leases, range compares, and duplicate write keys within a `Txn` branch `[ops.rs:Request::decode]`, `[ops.rs:apply]`, `[grpc.rs:EtcdKv]`.
- `Node::drain` calls `std::process::exit(0)` on `Action::Retired` once the new epoch no longer needs the replica `[node.rs:Node::drain]`.

## Side Effects
- Allocator: Registers `mimalloc::MiMalloc` as `#[global_allocator]` `[main.rs:GLOBAL]`.
- Threads & Tasks: Spawns `Node` thread, `Applier` thread, `Persister` writer thread, background snapshot encoding threads (`apply.rs`), and Tokio tasks for peer TCP/QUIC I/O, line clients, and optional Tonic `--etcd` gRPC server `[main.rs:main]`, `[node.rs:Node::run]`, `[apply.rs:Applier::snapshot]`.
- Disk & Network: Reads/writes `<data>/records.log` and `<data>/snapshot.bin` (or `wal/` + `groups/` in multi-group mode), binds peer/client/etcd sockets, and invokes `std::process::exit` on fatal startup/server errors or retirement `[main.rs:main]`, `[node.rs:Node::drain]`.

## Verification
- Run: `cargo test -p kv-tokio`
