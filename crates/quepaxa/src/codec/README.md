# codec

## Overview
Low-level Wire v4 binary framing, bounded zero-copy `Reader`, sub-message encoding/decoding, and flush-time packet coalescing for `crates/quepaxa/src/codec.rs`.

## Interface
- `[io.rs:Reader]`: `pub(crate)` zero-copy cursor over `&Bytes` with bounded count and value readers (`new`, `pos`, `remaining`, `finish`, `sub_reader`, `checked_u32_count`, `checked_count`, `proposal`, `proposal_bounded`, `peek_u8`, `opt_proposal`, `wire_proposal` [`pub(super)`], `take`, `u8`, `u16`, `u32`, `u64`, `head`, `data_id`, `value`, `value_bounded`).
- `[io.rs:put_head]`, `[io.rs:put_data_id]`, `[io.rs:put_value]`, `[io.rs:put_proposal]`, `[io.rs:put_opt_proposal]`: `pub(crate)` little-endian field encoders.
- `[io.rs:coalesce_outbound]`, `[io.rs:has_coalesce_pair]`: `pub(crate)` packet coalescer (`has_coalesce_pair` zero-alloc precheck; `has_coalesce_pair` gated under `#[cfg(test)]` in `codec.rs`).
- `[io.rs:DATA_ID_LEN]`, `[io.rs:write_sub_message]`, `[io.rs:decode_body]`: `pub(super)` sub-message serializers and decoders for all 14 Wire v4 `Body` variants.

## Invariants
- `[io.rs:Reader::checked_count]`, `[io.rs:Reader::value_bounded]`, `[io.rs:Reader::take]`, `[io.rs:Reader::finish]`: Validate item counts against remaining buffer bytes (`item_min_bytes`) and `max_value_bytes` before allocating, and reject trailing data.
- `[io.rs:coalesce_outbound]`: Coalesces only unextended single-message Wire v4 frames (`<= COALESCE_MAX_FRAME_BYTES`, empty `tail()`, matching `(to, class, sender)`), capped at `MAX_BATCH_MESSAGES` (256) and `max_packet_bytes.min(COALESCE_MAX_PACKET_BYTES)` while preserving per-`(to, class)` FIFO order.

## Side Effects
- None

## Verification
- Run: `cargo test -p quepaxa`
