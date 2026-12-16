# codec

## Overview
Low-level Wire v5 binary framing, bounded `Reader` domain helpers (extending the primitive cursor in `../wire.rs`), sub-message encoding/decoding, and flush-time packet coalescing for `crates/quepaxa/src/codec.rs`.

## Interface
- `[io.rs:Reader]`: Adds domain-level Wire v5 readers (`proposal`, `proposal_bounded`, `opt_proposal`, `head`, `data_id`, `wire_proposal` [`pub(super)`]) on top of `crate::wire::Reader`.
- `[io.rs:put_head]`, `[io.rs:put_data_id]`, `[io.rs:put_value]`, `[io.rs:put_proposal]`, `[io.rs:put_opt_proposal]`: `pub(crate)` little-endian field encoders.
- `[io.rs:coalesce_outbound]`, `[io.rs:has_coalesce_pair]`: `pub(crate)` packet coalescer (`has_coalesce_pair` zero-alloc precheck; `has_coalesce_pair` gated under `#[cfg(test)]` in `codec.rs`).
- `[io.rs:DATA_ID_LEN]`, `[io.rs:write_sub_message]`, `[io.rs:decode_body]`: `pub(super)` sub-message serializers and decoders for all 14 Wire v5 `Body` variants.

## Invariants
- `[io.rs:seal_wire_crc]`, `[io.rs:seal_wire_crc_with_tail_crc]`: `pub(super)` Wire v5 CRC32C helpers (including GF(2) zero-read tail-CRC combination).
- `[../wire.rs:Reader::checked_count]`, `[../wire.rs:Reader::value_bounded]`, `[../wire.rs:Reader::take]`, `[../wire.rs:Reader::finish]`: Validate item counts against remaining buffer bytes (`item_min_bytes`) and `max_value_bytes` before allocating, and reject trailing data.
- `[io.rs:coalesce_outbound]`: Coalesces only unextended single-message Wire v5 frames (`<= COALESCE_MAX_FRAME_BYTES`, empty `tail()`, matching `(to, class, sender, from_incarnation)`), flushing on class transitions so high-priority consensus messages never overtake earlier bulk messages for the same peer, capped at `MAX_BATCH_MESSAGES` (256) and `max_packet_bytes.min(COALESCE_MAX_PACKET_BYTES)`.

## Side Effects
- None

## Verification
- Run: `cargo test -p quepaxa`
