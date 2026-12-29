# Frequently asked questions

These answers match the FAQ published on the
[quepaxa landing page](https://dyxushuai.github.io/quepaxa/).

## How does quepaxa avoid Raft election-timeout stalls?

A preferred proposer drives a 1-RTT fast path, while followers forward writes and hedge stalled
slots using ChaCha20 priorities. When a leader pauses, slows down, or dies, hedged proposers
keep committing without waiting for an election timeout.

## How does quepaxa compare to OpenRaft and etcd?

Under heavy writes and leader faults, quepaxa stays flat: 6.3 ms p50 at 50k PUT/s on 3-node
fsynced LAN (vs. 1,813 ms on OpenRaft 0.10.1) and a 53 ms leader SIGKILL gap with 0 errors.
OpenRaft leads on 90% GET LAN workloads and 4 KiB WAN writes.

## Why is the core sans-IO and no_std?

The core crate depends only on `bytes` and never calls a clock, socket, or disk API. You feed
it `Input` events and run the returned `Persist`, `Send`, and `Commit` actions, so the same
engine runs in Tokio, custom loops, embedded `#![no_std]` targets, WebAssembly, C apps, and
simulators.

## How do linearizable reads work without leader leases or clocks?

Any replica can call `read_barrier` to run one quorum round without allocating a log slot or
writing to disk. Once your state machine applies through the returned slot, reads see every
prior write without trusting wall clocks or leader leases.

## Can I embed quepaxa from C, C++, Go, Swift, or mobile apps?

Yes. `quepaxa-ffi` ships the frozen C ABI 2.0 (`include/quepaxa.h`) with prebuilt binaries on
GitHub Releases for Linux, macOS, Windows, Android (16 KB page-aligned `jniLibs`), and iOS
(`XCFramework`).

## How does multi-group consensus scale in quepaxa-multi?

`quepaxa-multi` pins groups to single-owner `MultiShard` threads with active-only timers,
keeping 1,024 idle groups at 0 wakeups and 0.001% CPU. Cross-group durable writes coalesce into
shared WAL fsync batches (148x to 228x commits per fsync), while `SnapshotBudget` throttles
neighbor snapshots.

## How is crash-recovery safety verified?

Safety modules have zero clock dependencies and block outgoing safety frames behind
`Action::Persist`. The repo checks agreement, durability, reads, and reconfiguration with
TLA+/TLAPS specs, Verus proofs, deterministic crash simulation, model checking, Bolero fuzzing,
and Miri on `quepaxa-ffi`.

## When should I not use quepaxa?

Skip quepaxa for Byzantine or untrusted voters, vote-only witnesses, or turnkey database
deployments. Also benchmark inline-log Raft engines if your workload is read-dominated on LAN
or heavy on `>= 4 KiB` WAN writes.
