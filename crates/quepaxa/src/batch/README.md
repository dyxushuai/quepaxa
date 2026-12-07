# batch

## Overview
Wire encoding and zero-copy decoding of slot batches, inline entries, data-batch references, and data-batch content for `crates/quepaxa/src/batch.rs`.

## Interface
- `[wire.rs:encode]`, `[wire.rs:encode_pieces]`, `[wire.rs:encode_hedged_pieces]`: `pub(crate)` batch encoders setting count headers and `HAS_CHANGES_FLAG`, `HAS_REFS_FLAG`, and `HEDGE_FLAG`.
- `[wire.rs:is_hedge]`, `[wire.rs:changes]`, `[wire.rs:refs]`: `pub(crate)` header-flagged batch scanners that skip scanning in O(1) when the corresponding header bit is unset.
- `[wire.rs:decode_pieces]`, `[wire.rs:decode_expanded]`, `[wire.rs:decode_content]`, `[wire.rs:all_content_keys]`: `pub(crate)` zero-copy decoders (`decode` under `#[cfg(test)]`) and non-allocating key predicate check (`all_content_keys`).
- `[wire.rs:put_ref]`, `[wire.rs:read_header]`, `[wire.rs:parse_ref]`: `pub(super)` framing helpers.

## Invariants
- `[wire.rs:decode_pieces]`, `[wire.rs:decode_expanded]`, `[wire.rs:decode_content]`, `[wire.rs:all_content_keys]`, `[wire.rs:changes]`, `[wire.rs:refs]`, `[wire.rs:is_hedge]`: Reject `id == u64::MAX`, allow `ENTRY_RECONFIGURE` only with `HAS_CHANGES_FLAG` and `ENTRY_REF` only with `HAS_REFS_FLAG` and 8-byte `REF_PAYLOAD`, restrict `decode_content`/`all_content_keys` to unflagged `ENTRY_APP` batches, and reject trailing bytes (`r.finish()`).
- `[wire.rs:encode]`, `[wire.rs:encode_pieces_with]`: Assert item/piece count `< 2^29` so counts never overlap the top 3 header flag bits.

## Side Effects
- None

## Verification
- Run: `cargo test -p quepaxa`
