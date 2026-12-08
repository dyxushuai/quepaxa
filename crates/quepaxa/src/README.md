# src

## Overview
Core `no_std + alloc` sans-IO QuePaxa implementation: public types and guide chapters, Wire v5 and Durable v4 framing, CRC-32C, data-batch content custody, commit deduplication, `SlotProposer` / `Register` consensus primitives, deterministic `Schedule`, `CoreState` snapshots, online `PipelineTuner`, and the `Replica` state machine.

## Interface
- `[lib.rs]`: `#![no_std]` crate root re-exporting `Action`, `Config`, `DropReason`, `Error`, `Input`, `MemberView`, `Metrics`, `Outbound`, `OutboundClass`, `Entry`, `PacketHeader`, `peek_header`, `Frame`, `Replica`, `NodeId`, `PersistId`, `ProposalId`, `Slot`, `Timestamp`, `pub mod guide`, and `#[cfg(quepaxa_model)] pub mod inspect`, plus compile-time `Send + Sync` checks.
- `[api.rs:Input]`, `[api.rs:OutboundClass]`, `[api.rs:Outbound]`, `[api.rs:DropReason]`, `[api.rs:Action]`, `[api.rs:Metrics]`, `[api.rs:MemberView]`, `[api.rs:Error]`, `[api.rs:Config]`, `[api.rs:ValidatedConfig]`: External event, action, metric, error, validated configuration types, and Wire v5 traffic-class bit helpers (`outbound_class`, `OutboundClass::encode_wire_bits`, `OutboundClass::from_wire_flags`).
- `[batch.rs:Entry]`, `[batch.rs:Kind]`, `[batch.rs:Item]`, `[batch.rs:DataId]`, `[batch.rs:Ref]`, `[batch.rs:Piece]`, `[batch.rs:Builder]`, `[batch.rs:PieceBuilder]`, `[batch.rs:piece_weight]`, `[batch.rs:fits_alone]`: Batch entry structures, byte-budget builders, and wire codec re-exports.
- `[codec.rs:PacketHeader]`, `[codec.rs:peek_header]`, `[codec.rs:Envelope]`, `[codec.rs:WireProposal]`, `[codec.rs:Body]`, `[codec.rs:Message]`, `[codec.rs:Packet]`, `[codec.rs:DecodedPacket]`, `[codec.rs:WireCtx]`, `[codec.rs:decode_fast]`, `[codec.rs:reply_proposal]`: Wire v5 zero-alloc header inspection, packet types, fast decoder, and `pub(crate)` framing constants (`HEADER_LEN`, `FLAG_BROADCAST`, `FLAG_HAS_EXT`, `CRITICAL_MASK`, `SUB_FLAG_CRITICAL`, `MAX_BATCH_MESSAGES`, `COALESCE_MAX_FRAME_BYTES`, `COALESCE_MAX_PACKET_BYTES`) plus `[wire.rs]` re-exports.
- `[content.rs:PinError]`, `[content.rs:Store]`: Bounded per-origin and global data-batch cache with slot pinning, retention leases, eviction watermarks, and durability tracking.
- `[core_state.rs:CoreState]`: Snapshot metadata (`cluster_id`, `next`, `leaders`, `schedule`, `dedup`) v7 encoder (with trailing CRC-32C) and recovery/adoption decoders.
- `[crc.rs:crc32c]`, `[crc.rs:crc32c_append]`, `[crc.rs:crc32c_append2]`: Hardware-accelerated (x86_64 SSE4.2, aarch64 CRC) CRC-32C with slicing-by-8 software fallback.
- `[dedup.rs:Dedup]`: Commit-time deduplication tracking up to `INCARNATIONS_KEPT` (4) incarnations per origin.
- `[durable.rs:Record]`: Durable v4 framed log records (`Incarnation`, `Recorder`, `Reservation`, `Decided`, `Compacted`, `Data`) with CRC-32C protection and two-segment `Frame`s.
- `[frame.rs:Frame]`: 64-byte two-segment (`head` + `tail`) zero-copy byte buffer with split-invariant `PartialEq` and `Hash`.
- `[guide.rs]`: Public `guide` documentation modules (`driving`, `durability`, `snapshots`, `reads`, `membership`, `tuning`, `operations`, `protocol`) included from `../docs/*.md`.
- `[inspect.rs:FastHasher]`, `[inspect.rs:fast_hash64]`, `[inspect.rs:ProposalView]`, `[inspect.rs:RegisterView]`, `[inspect.rs:Observation]`, `[inspect.rs:Inspection]`, `[inspect.rs:EntryProbes]`, `[inspect.rs:DataIdView]`, `[inspect.rs:DiskCustody]`, `[inspect.rs:custody]`: `#[cfg(quepaxa_model)]` state and disk-custody verification views.
- `[pipeline_tuner.rs:PipelineTuner]`: Bounded-memory online `in_flight_slots` ladder controller (`new`, `current`, `reset`, `note_decided`, `on_saturated`, `on_distress`, `on_peer_commit`, `on_slot_committed`, `check_invariants`).
- `[proposal.rs:LEADER_PRIORITY]`, `[proposal.rs:ValueKey]`, `[proposal.rs:Proposal]`: Priority-ordered proposal identity and values (`LEADER_PRIORITY = u64::MAX`).
- `[proposer.rs:Reply]`, `[proposer.rs:Progress]`, `[proposer.rs:ProposerRole]`, `[proposer.rs:SlotProposer]`: Per-slot QuePaxa proposer state machine (Alg. 4).
- `[recorder.rs:Register]`, `[recorder.rs:Summary]`: Per-slot interval summary recorder register (Alg. 3) with `would_change` and `proptest` suites (`register_upholds_recorder_invariants`, `would_change_predicts_record`, `arbitrary_register_step_upholds_invariants_and_would_change`).
- `[rng.rs:ChaCha20]`: Deterministic RFC 8439 ChaCha20 priority generator (`1..u64::MAX`).
- `[schedule.rs:LAG]`, `[schedule.rs:MAX_MEMBERS]`, `[schedule.rs:BatchKind]`, `[schedule.rs:encode_change]`, `[schedule.rs:decode_change]`, `[schedule.rs:Schedule]`: Deterministic log-derived leader/epoch schedule (`LAG = 64`, `ROTATE_AFTER = 8`).
- `[types.rs:NodeId]`, `[types.rs:Slot]`, `[types.rs:Timestamp]`, `[types.rs:ProposalId]`, `[types.rs:PersistId]`, `[types.rs:Step]`, `[types.rs:MAX_STEP]`, `[types.rs:MAX_SLOT]`, `[types.rs:READ_ID_BASE]`: Core identity, slot, time, and bound definitions.
- `[wire.rs:MAGIC]`, `[wire.rs:WIRE_VERSION]`, `[wire.rs:DecodeError]`, `[wire.rs:Reader]`: Leaf Wire v5 magic/version constants, decode error variants, and bounded zero-copy primitive cursor.
- Subdirectories:
  - `./api/README.md`: `Config` and `ValidatedConfig` validation.
  - `./batch/README.md`: Batch piece wire serialization and zero-copy scanners.
  - `./codec/README.md`: Wire v5 `Reader`, sub-message IO, and packet coalescing.
  - `./pipeline_tuner/README.md`: Ladder scoring math, `TailWindow`, `PeerTracker`, and `proptest` suites.
  - `./replica/README.md`: Sans-IO `Replica` state machine and all replica subsystems.

## Invariants
- `[lib.rs]`: Production builds forbid `unwrap`, `expect`, and `panic` (`#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]`) and statically assert `Send + Sync` for all public API types.
- `[recorder.rs:Register]`, `[proposer.rs:SlotProposer]`, `[schedule.rs:Schedule]`, `[dedup.rs:Dedup]`: Timing-free consensus core (`FR1`–`FR4`) reads no clocks; `Register::step` is monotonic, `SlotProposer` uses `LEADER_PRIORITY` only as `ProposerRole::Leader` on `FIRST_STEP` (4), `Schedule::fits` bounds history/epoch progression by `LAG`, and `Dedup::decode` rejects `id == u64::MAX` (with batch decoding and `Replica::propose` via `READ_ID_BASE` enforcing the same bound before `first_time`/`contains`).
- `[content.rs:Store]`: Pinning checks byte length and CRC-32C (`PinError::Mismatch`), eviction trims only unpinned batches per origin, and `evicted` watermarks track trimmed `(incarnation, seq)` pairs.
- `[durable.rs:Record::decode]`, `[core_state.rs:CoreState::decode]`, `[codec.rs:decode_fast]`: Enforce exact version tags (`4`/`7`/`5`), CRC-32C integrity, critical flag masks, cluster IDs, and bounded allocations prior to decoding payloads.
- `[frame.rs:Frame]`: `from_parts` promotes `tail` to `head` when `head` is empty; `PartialEq` and `Hash` are invariant to the split boundary.
- `[rng.rs:ChaCha20::priority]`: Never yields `0` or `LEADER_PRIORITY`.

## Side Effects
- `[crc.rs:has_sse42]`: Caches CPUID SSE4.2 support in a process-wide `AtomicU8` on x86_64 when `sse4.2` is not statically enabled.
- `[replica/README.md]`: `Replica` mutates in-memory protocol state and emits `Action`s for caller-driven network, disk, and application side effects; all other modules in `src/` are pure in-memory data structures and codecs.

## Verification
- Run: `cargo test -p quepaxa`
