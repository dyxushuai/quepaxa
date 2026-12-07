# benches

## Overview
Criterion benchmark suite exercising `Replica` hot paths (propose-to-commit, 64 KiB forwarding, 1,000-entry backlog, malformed packet rejection, 10k-slot compaction, zero-copy broadcast, and outbound coalescing) through the public sans-IO API.

## Interface
- `[replica.rs:bench]`: Criterion benchmark group entrypoint (`criterion_group!`, `criterion_main!`) defining groups `"replica"`, `"compaction"`, `"broadcast"`, and `"coalesce"`.
- `[replica.rs:verify_five_member_broadcast_zero_copy]`, `[replica.rs:verify_multi_slot_coalesce_and_fence]`: Pre-benchmark verification checks run inside `bench_phase2_broadcast_and_coalesce`.

## Invariants
- `[replica.rs:deliver]`: Releases `Action::Persist`'s `then` messages and feeds `Input::Persisted(id)` in sequence through an in-memory `VecDeque`, preserving persist-before-send ordering.
- `[replica.rs:verify_five_member_broadcast_zero_copy]`: Verifies 5-member `Data` dissemination emits 4 `FLAG_BROADCAST` frames sharing the same `tail_bytes` allocation pointer.
- `[replica.rs:verify_multi_slot_coalesce_and_fence]`: Verifies initial slot `RecordRequest`s are held behind the `Reservation` `Persist` (`Action::Send` empty until persisted) and 8 stalled-slot retransmits coalesce into 4 packets (`msg_count == 8`).

## Side Effects
- `[replica.rs:bench]`: Instantiates in-memory `Replica` clusters and emits Criterion timing/report output when run under `cargo bench`.

## Verification
- Run: `cargo test -p quepaxa --benches` (or `cargo bench -p quepaxa --bench replica`)
