# proto

## Overview
Internal protobuf schema (`raft.proto`) for the `openraft-kv` benchmark server, defining peer Raft replication/election/snapshot RPCs, follower-to-leader client forwarding, and benchmark harness control RPCs.

## Interface
- `openraftkv.RaftPeer`: gRPC service with consensus RPCs (`StreamAppend`, `Vote`, `PreVote`, `InstallSnapshot`, `TransferLeader`), client forwarding (`ForwardPut`, `ForwardRange`, `ForwardKv`), and harness control (`Init`, `Status`, `MoveLeader`) `[raft.proto:RaftPeer]`.
- `Empty` / `BytesMsg`: Generic empty and raw-byte envelope messages `[raft.proto:Empty]`, `[raft.proto:BytesMsg]`.
- `ForwardPutReq` / `ForwardPutResp`: Dedicated forwarded `Put` RPC carrying `revision`, `redirected`, and `leader_id` `[raft.proto:ForwardPutReq]`, `[raft.proto:ForwardPutResp]`.
- `ForwardRangeReq` / `ForwardRangeResp`: Dedicated forwarded single-key linearizable `Range` RPC carrying `revision`, `found`, `value`, `redirected`, `leader_id`, `create_revision`, `mod_revision`, and `version` `[raft.proto:ForwardRangeReq]`, `[raft.proto:ForwardRangeResp]`.
- `ForwardKvResp`: General forwarded `KvRequest`/`KvResponse` envelope (`data`, `redirected`, `leader_id`) `[raft.proto:ForwardKvResp]`.
- `StatusResp` / `MoveLeaderReq`: Cluster status (`node_id`, `has_leader`, `leader_id`, `term`, `initialized`) and leader transfer target (`target_id`) `[raft.proto:StatusResp]`, `[raft.proto:MoveLeaderReq]`.

## Invariants
- `redirected = true` on `ForwardPutResp`, `ForwardRangeResp`, and `ForwardKvResp` indicates the target node was no longer leader and did not propose/execute the operation, supplying `leader_id` for redirect handling `[raft.proto:ForwardPutResp]`, `[raft.proto:ForwardRangeResp]`, `[raft.proto:ForwardKvResp]`.

## Side Effects
- None (compiled at build time by `../build.rs`).

## Verification
- Run: `cargo test --manifest-path examples/kv-tokio/bench/openraft/Cargo.toml`
