# examples

## Overview
End-to-end C smoke example driving a 3-replica in-process cluster through the `quepaxa.h` C ABI with in-memory message queues and synchronous persistence.

## Interface
- `main` `[smoke.c:main]`: Verifies ABI version constants (`QPX_ABI_VERSION_MAJOR`, `QPX_ABI_VERSION_MINOR`, `qpx_abi_version`), creates 3 replicas via `qpx_config_new`, `qpx_config_set` (`QPX_CONFIG_MAX_IN_FLIGHT_SLOTS`), and `qpx_replica_bootstrap`, checks `qpx_is_member`, `qpx_is_idle` before startup persist drains and after timers settle, checks `qpx_wire_cluster_id`, `qpx_incarnation`, and `qpx_peek_header` (both valid Wire v5 and bogus headers), calls `qpx_note_peer_rtt` while actions are undrained, proposes 5-byte (`"hello"`) and 2048-byte (`0x5A`) payloads via `qpx_propose`, delivers packets via `qpx_handle_message`, drives timers via `qpx_next_deadline` and `qpx_handle_timeout`, validates `qpx_emitted_index`, `qpx_members_count`, `qpx_member`, and `qpx_metric` (`QPX_METRIC_SLOTS_DECIDED`), verifies the snapshot capture, pre-check, and install round-trip (`qpx_commit_index`, `qpx_core_state`, `QPX_BUFFER_TOO_SMALL`, `qpx_can_install_snapshot`, `qpx_install_snapshot`, `QPX_IGNORED`, `qpx_fence`), and frees handles with `qpx_replica_free`.
- `drain` `[smoke.c:drain]`: Internal poll loop draining `qpx_poll` until `QPX_EMPTY`, handling `QPX_ACTION_SEND`, `QPX_ACTION_PERSIST` (`qpx_action_record`, `qpx_action_then`), and `QPX_ACTION_COMMIT` (`qpx_action_entry`), then calling `qpx_persisted` with the highest persist id.
- `enqueue` `[smoke.c:enqueue]`: Internal helper concatenating two-segment (`head`, `tail`) outbound frames into the in-memory `net` queue and asserting Wire v5 header fields via `qpx_peek_header`.
- `check` `[smoke.c:check]`: Internal error helper inspecting negative `QPX_*` status codes, querying `qpx_last_error` and `qpx_status_str`, and exiting on failure.

## Invariants
- `[smoke.c:N]` / `[smoke.c:CAP]`: Fixed 3-replica cluster (`N = 3`) with static message queue capacity `CAP = 4096` (`assert(net_len < CAP)` in `[smoke.c:enqueue]`) and at most 64 persist ids buffered per `drain` pass (`assert(n_persisted < 64)` in `[smoke.c:drain]`).
- `[smoke.c:drain]`: Defers `qpx_persisted` until `qpx_poll` returns `QPX_EMPTY` because `qpx_persisted` is a mutating call, and acknowledges only the highest persist id (`persisted[n_persisted - 1]`).
- `[smoke.c:main]`: Asserts matching `qpx_wire_cluster_id` across all replicas, `incarnation == 1`, two-segment `tail` observation (`saw_tail == 1`), and `emitted == committed[i]` on every replica.
- `[smoke.c:main]`: Uses deterministic synthetic seed bytes (`i * 31 + k`) for demonstration only; production callers must supply fresh CSPRNG bytes.

## Side Effects
- `[smoke.c:net]` / `[smoke.c:net_len]` / `[smoke.c:committed]` / `[smoke.c:saw_payload]` / `[smoke.c:saw_large]` / `[smoke.c:saw_tail]` / `[smoke.c:expected_wire_id]`: Mutates file-scope static globals.
- `[smoke.c:enqueue]` / `[smoke.c:main]`: Heap-allocates outbound packet buffers with `malloc` and frees them with `free` upon message delivery.
- `[smoke.c:check]` / `[smoke.c:main]`: Writes status output to `stdout`/`stderr` (`printf`, `fprintf`) and terminates via `exit(1)` on C ABI errors.

## Verification
- Run: `cargo build --release -p quepaxa-ffi && cc -I crates/quepaxa-ffi/include crates/quepaxa-ffi/examples/smoke.c target/release/libquepaxa_ffi.a -lpthread -ldl -lm -o /tmp/qpx_smoke && /tmp/qpx_smoke`
