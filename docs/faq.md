# Frequently asked questions

These concise answers match the structured FAQ published on the
[quepaxa landing page](https://dyxushuai.github.io/quepaxa/) and cover protocol behavior,
performance tradeoffs, bindings, and verification.

## What is quepaxa?

quepaxa is a fast, low-latency Rust implementation of the QuePaxa (SOSP 2023) consensus
protocol. It provides a sans-IO, `#![no_std]` replicated state machine engine that commits in
one round trip on the fast path, scales across thousands of groups via `quepaxa-multi`, and
exposes a frozen C ABI 2.0 via `quepaxa-ffi`.

## How does quepaxa avoid Raft election-timeout stalls?

Instead of exclusive leader leases and election timeouts, a preferred proposer drives a 1-RTT
fast path with adaptive slot pipelining, while followers forward entries and hedge stalled
slots using ChaCha20 randomized priorities. When a leader is slow, paused, partitioned, or
killed, hedged proposers keep committing without waiting for an election timeout.

## How does quepaxa compare to OpenRaft and etcd?

On write-heavy and fault-injection benchmarks, quepaxa avoids leader-queue spikes and
election stalls: at 50k PUT/s on a 3-node fsynced ext4 LAN cluster it achieved 6.3 ms p50 and
12.6 ms p99 with 0 errors (versus 1,813 ms p50 on OpenRaft 0.10.1), and survived leader
SIGKILL at 5k/s with 0 errors and a 53 ms median gap. On read-dominated LAN workloads (90%
GET) or large 4 KiB WAN payloads, OpenRaft leads because of leader-heartbeat reads and inline
log replication.

## Why is quepaxa sans-IO and no_std?

The core `quepaxa` crate depends only on `bytes` and touches no network, disk, thread, or
clock. Callers feed it `Input` events and carry out `Action` values (`Persist`, `Send`,
`Commit`, `ReadReady`). This makes the exact same consensus core embeddable in Tokio, custom
event loops, embedded `#![no_std]` targets, WebAssembly, C programs, and deterministic
simulators.

## How do linearizable reads work without leader leases or clocks?

Any replica calls `read_barrier` to execute one quorum round without allocating a log slot or
writing to disk. Once the application has applied through the reported slot in `ReadReady`,
reads see every write completed before the barrier without trusting local wall-clock drift or
leader leases.

## Can I embed quepaxa from C, C++, Go, Swift, or mobile platforms?

Yes. `quepaxa-ffi` exposes the frozen C ABI 2.0 (`include/quepaxa.h`) with prebuilt static
and shared libraries on GitHub Releases for Linux (`x86_64`, `aarch64`), macOS (`x86_64`,
`arm64`), Windows (`x64`, `arm64`), Android (`jniLibs` with 16 KB page alignment), and iOS
(`XCFramework`).

## How does multi-group consensus scale with quepaxa-multi?

`quepaxa-multi` pins groups to single-owner `MultiShard` threads using zero-copy routing on
`cluster_id[0..8]`. It uses active-only timers (`0` idle wakeups and `0.001%` CPU across
`1,024` idle groups), coalesces cross-group durable writes into one shared WAL `fsync`
(`148.56x` to `228.40x` commits per fsync), and throttles neighbor snapshots via
`SnapshotBudget`.

## How is quepaxa verified for crash-recovery safety?

Safety modules are strictly timing-free and guarded by structural persist-before-send gates.
The repository verifies agreement, validity, durability, reads, and reconfiguration with
TLA+/TLAPS specs and trace validation, Verus deductive proofs, deterministic simulation with
torn-write crash recovery, delay-bounded model checking, Bolero fuzzing, Miri on
`quepaxa-ffi`, seeded-bug canaries, and mutation baselines.

## When should I not use quepaxa?

Do not use quepaxa for Byzantine or untrusted voting members, vote-only witness topologies, or
when you want a turnkey distributed database daemon instead of an embeddable consensus
library. Also evaluate inline-log Raft engines if your workload is strictly read-dominated on
LAN with leader-lease reads or dominated by large (`>= 4 KiB`) WAN writes.
