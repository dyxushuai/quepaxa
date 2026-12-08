# api

## Overview
Replica configuration definition and validation (`Config`, `ValidatedConfig`) for `crates/quepaxa/src/api.rs`.

## Interface
- `[config.rs:Config]`: `pub struct` (`#[non_exhaustive]`) holding cluster identity (`cluster_id`, `id`, `members`, `seed`), batch/message/window/proposal/byte limits (`max_outstanding_bytes`), timer bounds (`retransmit_interval`, `hedge_min`, `hedge_max`, `follow_interval`), `leader_order`, placement settings (`placement`, `probe_peer_rtt`, `placement_sustain`, `placement_hold`), `inline_batch_bytes`, `content_cache_bytes`, and `tune_in_flight_slots`, with `Config::new` and a redacting `Debug` impl.
- `[config.rs:ValidatedConfig]`: `pub(crate)` proof token wrapping a validated `Config` (`as_config`, `into_inner`).
- `[config.rs:Config::content_cache_cap]`, `[config.rs:Config::outstanding_bytes_cap]`, `[config.rs:Config::into_validated]`, `[config.rs:Config::leaders]`, `[config.rs:Config::wire_cluster_id]`, `[config.rs:Config::validate]`: `pub(crate)` configuration validation and derivation methods.

## Invariants
- `[config.rs:Config::validate]`: Enforces non-empty unique `members` (`<= 1024`), `max_batch_bytes >= 64`, `max_message_bytes >= 2 * max_batch_bytes + 1024`, `inline_batch_bytes >= 64`, `content_cache_bytes >= max_batch_bytes`, `max_outstanding_bytes >= max_batch_bytes`, `1 <= max_in_flight_slots <= LAG` (64), `0 <= hedge_min <= hedge_max` with `hedge_max > 0`, `max_outstanding_proposals > 0`, `retransmit_interval > 0`, and `leader_order` being a permutation of `members`.
- `[config.rs:Config::wire_cluster_id]`: Mixes a deterministic 64-bit FNV-1a digest of sorted `members`, `max_batch_bytes`, and any non-canonical `leader_order` into `cluster_id[8..16]` (preserving `cluster_id[0..8]`), isolating mismatched cluster parameters on the wire.
- `[config.rs:Config::fmt]`: Redacts `seed` as `"[redacted]"` in `Debug` output.

## Side Effects
- None

## Verification
- Run: `cargo test -p quepaxa`
