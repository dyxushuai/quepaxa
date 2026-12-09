# src

## Overview
Implementation of `openraft-kv`, a minimal fsync-backed Openraft 0.10.1 KV server exposing etcd's v3 KV gRPC API for WAN/LAN benchmarking against `kv-tokio` and `etcd`.

## Interface
- `main`: CLI entrypoint running server mode (`--id`, `--members`, `--peer`, `--etcd`, `--data`, `--heartbeat-ms`, `--election-min-ms`, `--election-max-ms`, `--snapshot-every`, `--max-payload-entries`, `--replication-lag-threshold`, `--purge-batch-size`) or `ctl --endpoint <host:port> init|leader|transfer <node_id>` `[main.rs:main]`, `[main.rs:run_server]`, `[main.rs:run_ctl]`.
- `types`: `NodeId`, `KvEntry`, `RangeQuery`, `CmpOp`, `CmpTarget`, `TxnCompare`, `TxnOp`, `KvRequest`, `KvOpResult`, `KvResponseKind`, `KvResponse`, `in_range`, `TypeConfig`, `Raft`, `LogId`, `Vote`, `Entry`, `StoredMembership`, `SnapshotMeta`, `Snapshot`, `CommittedLeaderId`, and generated `pb::{mvccpb, etcdserverpb, openraftkv}` `[types.rs:TypeConfig]`, `[types.rs:KvRequest]`, `[types.rs:pb]`.
- `codec`: `WalRecord`, `SnapshotPayload`, `SnapshotWire`, and Raft/snapshot binary codecs (`encode_wal_vote`, `encode_wal_append`, `encode_wal_truncate`, `encode_wal_purge`, `decode_wal_record`, `encode_append_entries_req`, `decode_append_entries_req`, `encode_snapshot_payload`, `decode_snapshot_payload`, `encode_disk_snapshot`, `decode_disk_snapshot`, `encode_snapshot_wire`, `decode_snapshot_wire`), re-exporting KV codecs from `codec/kv.rs` `[codec.rs:WalRecord]`, `[codec.rs:encode_disk_snapshot]`, `[codec/kv.rs:encode_kv_request]`.
- `etcd_proto`: `key_value`, `key_values`, `parse_range`, `parse_delete`, `parse_txn`, and `op_response` converting between etcd v3 protobufs and internal KV requests/responses `[etcd_proto.rs:parse_range]`, `[etcd_proto.rs:parse_txn]`.
- `network`: `WireAppendResult`, `make_peer_channel`, `make_peer_client`, `NetworkFactory`, and `NetworkClient` (`RaftNetworkFactory` + `RaftNetworkV2` with `StreamAppend` and dedicated heartbeat/snapshot channels) `[network.rs:NetworkFactory]`, `[network.rs:NetworkClient]`.
- `store`: `LogStore` (`open`, `RaftLogReader`, `RaftLogStorage`) backed by CRC32-framed `raft.log` and a group-commit `sync_data()` writer thread `[store.rs:LogStore]`.
- `state_machine`: `StateMachine` (`open`, `get`, `range`, `RaftSnapshotBuilder`, `RaftStateMachine`) maintaining an in-memory `BTreeMap` and atomic `snapshot.bin` `[state_machine.rs:StateMachine]`.
- `server`: `NodeContext` (`new`) and `PeerService` (`new`, `RaftPeer` impl), re-exporting `EtcdKvService` (`new`, `Kv` impl) from `server/etcd.rs` `[server.rs:NodeContext]`, `[server.rs:PeerService]`, `[server/etcd.rs:EtcdKvService]`.

## Invariants
- `codec.rs` uses little-endian binary framing and `Reader::finish` rejects trailing bytes; disk snapshots append and verify a 4-byte `crc32fast` checksum `[codec.rs:decode_disk_snapshot]`.
- `etcd_proto.rs` refuses empty keys, non-zero `revision`, sorting, revision filters, negative limits, ranged `Compare`, leases, nested `Txn`, and duplicate/conflicting key writes in a `Txn` branch (`check_distinct_writes`) `[etcd_proto.rs:parse_range]`, `[etcd_proto.rs:parse_txn]`.
- `LogStore::open` truncates torn tails at EOF or 512-byte sector boundaries while rejecting mid-log corruption, and `limited_get_log_entries` caps replication batches at `MAX_REPLICATION_BATCH_BYTES` (1 MiB) `[store.rs:read_frames]`, `[store.rs:LogStore::limited_get_log_entries]`.
- `EtcdKvService::put` follows at most one clean `ForwardToLeader` redirect (never retrying a lost proposal) and accepts `lease`/`ignore_value`/`ignore_lease` on top-level `Put` (unlike `parse_put_op` inside `Txn`), while `EtcdKvService::compact` always returns `Status::unimplemented("compact is not supported")`; follower forwarding enforces `FORWARD_TIMEOUT` (7 s) and aborts via `wait_leader_lost` immediately on local leader change `[server/etcd.rs:EtcdKvService::put]`, `[server/etcd.rs:EtcdKvService::compact]`, `[server.rs:NodeContext::forward_put]`.
- `StateMachine` increments `revision` once per mutating write (`Put`, non-empty `DeleteRange`, or mutating `Txn` branch) and persists snapshots atomically via `snapshot.tmp` -> `sync_all` -> `rename` -> `sync_dir` `[state_machine.rs:apply_kv_request]`, `[state_machine.rs:persist_snapshot]`.

## Side Effects
- Allocator: Sets `mimalloc::MiMalloc` as `#[global_allocator]` `[main.rs:GLOBAL]`.
- Disk I/O: Durably creates `<data>`, reads/truncates/appends `<data>/raft.log` (`sync_data()`), and writes/renames `<data>/snapshot.bin` (`sync_all()`) `[store.rs:LogStore::open]`, `[state_machine.rs:persist_snapshot]`.
- Threads & Tasks: Spawns `"openraft-wal"` OS thread `[store.rs:LogStore::open]`, metrics coalescing task `[server.rs:NodeContext::new]`, `stream_append` task `[server.rs:PeerService::stream_append]`, and `spawn_blocking` snapshot tasks `[state_machine.rs:StateMachine]`.
- Network I/O: Serves tonic HTTP/2 gRPC on `--peer` and `--etcd` and maintains `PEER_POOL` (8) pooled channels per peer plus Raft replication/heartbeat/snapshot channels `[main.rs:run_server]`, `[server.rs:NodeContext::new]`, `[network.rs:NetworkFactory]`.

## Verification
- Run: `cargo test --manifest-path examples/kv-tokio/bench/openraft/Cargo.toml`
