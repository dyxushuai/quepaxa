# src

## Overview
Rust implementation of the stable QuePaxa C ABI (`1.1`), wrapping `quepaxa::Replica` and `quepaxa::Config` behind opaque handles, `catch_unwind` panic guards, action-drain enforcement, and thread-local error storage.

## Interface
- `lib.rs` `[lib.rs:qpx_abi_version]`, `[lib.rs:qpx_status_str]`, `[lib.rs:qpx_bytes]`, `[lib.rs:qpx_replica]`: Exports `QPX_ABI_VERSION_MAJOR` (`1`), `QPX_ABI_VERSION_MINOR` (`1`), status codes (`QPX_OK`..`QPX_IGNORED`, `QPX_ERR_*`), action kinds (`QPX_ACTION_*`), action/drop/outbound flags (`QPX_PERSIST_REPLACE`, `QPX_DROP_*`, `QPX_OUTBOUND_*`), `qpx_bytes`, opaque `qpx_replica`, `qpx_abi_version`, and `qpx_status_str`.
- `handle.rs` `[handle.rs:qpx_replica_new]`, `[handle.rs:qpx_replica_free]`, `[handle.rs:qpx_last_error]`: Replica handle creation from configuration and durable records, handle deallocation, and thread-local last-error retrieval.
- `config.rs` `[config.rs:qpx_config]`, `[config.rs:QPX_CONFIG_MAX_BATCH_BYTES]`, `[config.rs:qpx_config_new]`, `[config.rs:qpx_config_set]`, `[config.rs:qpx_config_set_leader_order]`, `[config.rs:qpx_config_free]`: Opaque configuration handle and `QPX_CONFIG_*` option constants (`1..13`) with constructor, option setter, leader-order setter, and destructor.
- `actions.rs` `[actions.rs:qpx_action]`, `[actions.rs:qpx_entry]`, `[actions.rs:qpx_poll]`, `[actions.rs:qpx_action_record]`, `[actions.rs:qpx_action_then]`, `[actions.rs:qpx_action_then_class]`, `[actions.rs:qpx_action_member]`, `[actions.rs:qpx_action_entry]`: Action structs and poll/accessor functions exposing borrowed action records, gated outbound messages, outbound priority classes, reconfigured member ids, and committed entries.
- `ops.rs` `[ops.rs:QPX_METRIC_MESSAGES_REJECTED]`, `[ops.rs:qpx_propose]`, `[ops.rs:qpx_propose_reconfiguration]`, `[ops.rs:qpx_propose_leader_order]`, `[ops.rs:qpx_read_barrier]`, `[ops.rs:qpx_handle_message]`, `[ops.rs:qpx_persisted]`, `[ops.rs:qpx_storage_failed]`, `[ops.rs:qpx_handle_timeout]`, `[ops.rs:qpx_next_deadline]`, `[ops.rs:qpx_commit_index]`, `[ops.rs:qpx_core_state]`, `[ops.rs:qpx_compact]`, `[ops.rs:qpx_install_snapshot]`, `[ops.rs:qpx_recover_new_cluster]`, `[ops.rs:qpx_set_in_flight_slots]`, `[ops.rs:qpx_note_peer_rtt]`, `[ops.rs:qpx_metric]`: Consensus proposals, membership/leader-order changes, read barriers, network/storage/timer inputs, snapshots/compaction/cluster recovery, pipeline tuning, shared peer RTT injection, and `QPX_METRIC_*` (`1..25`) queries.
- `query.rs` `[query.rs:qpx_packet_header]`, `[query.rs:qpx_member_view]`, `[query.rs:qpx_incarnation]`, `[query.rs:qpx_emitted_index]`, `[query.rs:qpx_wire_cluster_id]`, `[query.rs:qpx_peek_header]`, `[query.rs:qpx_members_count]`, `[query.rs:qpx_member]`, `[query.rs:qpx_is_idle]`: Wire v4 packet header inspection, incarnation, emitted-index, wire-cluster-id, and quiescence queries, and member view accessors.
- `status.rs` `[status.rs:code]`, `[status.rs:status_str]`: Internal translation from `quepaxa::Error` to `QPX_ERR_*` status codes and static NUL-terminated status strings.

## Invariants
- `[lib.rs:qpx_replica]` / `[lib.rs:ffi_guard]`: Non-test builds deny `clippy::unwrap_used`, `clippy::expect_used`, and `clippy::panic`; compile-time assertions require `qpx_replica: Send` and `qpx_config: Send + Sync`.
- `[handle.rs:with_inner]` / `[lib.rs:ffi_guard]`: Fallible and stateful C ABI entry points wrap execution in `catch_unwind` (whereas pure constant/static-string accessors `qpx_abi_version` and `qpx_status_str` return directly); a panic on a `qpx_replica` marks `h.poisoned = true` and returns `QPX_ERR_PANIC`, causing all subsequent calls on that handle to return `QPX_ERR_POISONED` until `qpx_replica_free`.
- `[handle.rs:mutate_with]` / `[actions.rs:qpx_poll]`: Mutating calls fail with `QPX_ERR_NOT_DRAINED` unless `h.drained` is true, clear `h.current`, pull newly generated actions into `h.queue`, and set `h.drained = h.queue.is_empty()`; `qpx_poll` pops into `h.current` (so borrowed `qpx_bytes` stay valid only until the next call on `h`) and sets `h.drained = true` when returning `QPX_EMPTY`.
- `[lib.rs:set_last_error]` / `[lib.rs:note]` / `[ops.rs:copy_out_bytes]`: Thread-local `LAST_ERROR` is cleared on every guarded call, strips interior NUL bytes, and falls back to `qpx_status_str` for negative status codes when no detailed message was set; `qpx_last_error` and `qpx_core_state` follow the two-call buffer sizing protocol (`QPX_BUFFER_TOO_SMALL` + `out_len`).
- `[lib.rs:valid_mut]` / `[lib.rs:valid_const]` / `[lib.rs:max_slice_len]`: Pointer arguments are validated for non-null and alignment, and slice lengths are checked against `isize::MAX / size_of::<T>()` before forming Rust slices.
- `[config.rs:qpx_config_set]` / `[ops.rs:qpx_install_snapshot]`: `qpx_config_set` checks option ids and field bounds (`u32` narrowing, `0..=1` flags, `0` resetting `content_cache_bytes` to `None`) while deferring cross-field validation to `Replica::new` (`QPX_ERR_INVALID_CONFIG`); `qpx_install_snapshot` maps `Ok(false)` to `QPX_IGNORED`.

## Side Effects
- `[lib.rs:LAST_ERROR]` / `[lib.rs:set_last_error]`: Updates thread-local `RefCell<String>` (`LAST_ERROR`) on guarded calls (no-op if TLS is already torn down).
- `[config.rs:qpx_config_new]` / `[config.rs:qpx_config_free]` / `[handle.rs:qpx_replica_new]` / `[handle.rs:qpx_replica_free]`: Allocates and frees boxed `qpx_config` and `qpx_replica` handles on the heap and copies input byte/node slices (`[handle.rs:bytes_from]`, `[ops.rs:ids_from]`).
- `[handle.rs:mutate_with]` / `[actions.rs:qpx_poll]`: Mutates in-memory `quepaxa::Replica` state, `VecDeque<Action>`, and handle flags without performing direct disk I/O, network I/O, or clock reads.

## Verification
- Run: `cargo test -p quepaxa-ffi`
