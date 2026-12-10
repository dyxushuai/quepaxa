# kv-bench

## Overview
Open-loop load generator supporting both `kv-tokio`'s line protocol and etcd's v3 KV gRPC API (`--protocol etcd`), measuring `--protocol etcd` latency from each request's intended Poisson arrival time without coordinated omission (while `lines` times from actual send time and skips >1 s late arrivals as `missed`).

## Interface
- `main`: CLI flags `--targets`, `--rate`, `--secs`, `--conns`, `--gets`, `--protocol` (`lines`|`etcd`), `--samples`, `--timeline`, `--fault-at`, `--start-at`, `--seed`, `--size`, `--rate-at`, and `parse_rate_at` `[main.rs:main]`, `[main.rs:parse_rate_at]`.
- `etcd::Load` / `etcd::run`: Open-loop Poisson schedule (`next_arrival`, `rate_at` step changes, `start_at` synchronization) and gRPC `Put`/`Range` driver returning `(Vec<Sample>, u64)` `[etcd.rs:Load]`, `[etcd.rs:run]`.
- `timeline`: `Sample` (`due_us`, `done_us`, `outcome`), `Outcome` (`Ok`, `Error`, `Unanswered`), `Sample::latency_us`, `percentile`, `intervals`, `longest_gap_us`, and `degraded_us` `[timeline.rs:Sample]`, `[timeline.rs:longest_gap_us]`, `[timeline.rs:degraded_us]`.
- `pb`: Generated protobuf modules (`mvccpb`, `etcdserverpb`) included from `../../pb.rs` `[main.rs:pb]`.

## Invariants
- `--size` must be `>= 17` bytes (`1` op byte + `8`-byte key + `>= 8`-byte value); `--start-at` and `--rate-at` are only accepted with `--protocol etcd`, and `parse_rate_at` requires strictly increasing non-negative `SECS:RATE` steps `[main.rs:main]`, `[main.rs:parse_rate_at]`.
- Every `Sample` records `due_us` (intended send time) so late sends or stalled servers are counted in full latency; outstanding requests after `until + GRACE` (`8s`) are aborted and recorded as `Outcome::Unanswered` `[etcd.rs:run]`, `[timeline.rs:Sample::latency_us]`.
- Line protocol connections back off exponentially (`BACKOFF_MIN = 10ms` to `BACKOFF_MAX = 200ms`) upon `BUSY` (`"ERR too many outstanding proposals"`), counting skipped arrivals as `shed` and >1 s late arrivals as `missed` `[main.rs:connection]`.

## Side Effects
- Network & Tasks: Opens `--conns` TCP (`lines`) or HTTP/2 gRPC (`etcd`) connections to `--targets`, spawning one task per connection (`lines`) or per Poisson arrival (`etcd`) `[main.rs:main]`, `[etcd.rs:run]`.
- Disk & Output: Writes CSV samples (`due_us,done_us,outcome`) to `--samples` when provided, prints throughput/latency/`STATS` lines to stdout, and logs grouped etcd gRPC errors to stderr `[main.rs:report]`, `[etcd.rs:run]`.

## Verification
- Run: `cargo test -p kv-tokio`
