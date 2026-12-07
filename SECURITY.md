# Security policy and threat model

## Threat model scope

QuePaxa implements a crash-recovery consensus protocol based on the QuePaxa SOSP 2023 specification.

- **Tolerated faults.** Crash-stop and crash-recovery failures of up to `f` of `2f + 1` voting members, network packet loss, duplication, reordering, asymmetric partitions, storage failures reported through `Input::StorageFailed`, and torn tail writes during crash recovery.
- **Out of scope.**
  - **Byzantine members.** Replicas with a valid `cluster_id` and `NodeId` are trusted not to forge conflicting votes, corrupt agreed values, or equivocate maliciously.
  - **Witness members.** Vote-only witnesses are not supported.
  - **Core transport authentication.** `crates/quepaxa` and `crates/quepaxa-multi` are sans-IO and perform no TLS or cryptographic peer authentication. Production deployments must isolate cluster peer ports or enable mutual TLS or QUIC peer verification in the host transport (see [`docs/transport.md`](docs/transport.md) for `examples/kv-tokio`'s TLS 1.3 ALPN and `WebPkiClientVerifier` mTLS setup; never use `--tls-self-signed` credentials in production).

## Randomness assumptions

`Config::seed: [u8; 32]` keys a per-replica `ChaCha20` keystream ([`crates/quepaxa/src/rng.rs`](crates/quepaxa/src/rng.rs)) to draw unpredictable proposal priorities in `[1, LEADER_PRIORITY - 1]`.

- Liveness under competing proposers relies on peers and network observers being unable to predict priorities.
- Callers must supply 32 bytes from an OS CSPRNG on every start and restart. Never hardcode, zero, or reuse a seed across restarts or replicas.
- `Config`'s `Debug` implementation redacts `seed` as `"[redacted]"` to prevent accidental log exposure.

## Durability and storage assumptions

Safety across crashes depends on [ADR 0002](docs/adr/0002-persist-before-send.md) and [`crates/quepaxa/docs/durability.md`](crates/quepaxa/docs/durability.md):

1. Persist records in `Action::Persist` order and sync them to non-volatile storage (`fsync` or `fdatasync`, plus directory sync on rename) before transmitting `then` messages or feeding `Input::Persisted(id)`.
2. For `replace: true` checkpoints, write a new file, `fsync` it, atomically rename it over the prior log, and `fsync` the parent directory.
3. Durable v4 records carry a Castagnoli CRC-32C ([`crates/quepaxa/src/durable.rs`](crates/quepaxa/src/durable.rs)), and QWAL v1 batches carry separate header and payload CRC-32Cs ([`examples/kv-tokio/src/wal/format.rs`](examples/kv-tokio/src/wal/format.rs)). Truncate only an incomplete tail at the end of the newest segment; halt startup on any mid-log checksum mismatch.
4. Never restart an existing `NodeId` with empty or stale storage, because doing so reuses prior `incarnation` numbers and top-priority `Reservation` fences. Rejoin with a new `NodeId` via `Replica::propose_reconfiguration`.
5. Report any storage write or sync error via `Input::StorageFailed` so the replica fences itself and stops emitting protocol messages.

## Untrusted input handling

- `crates/quepaxa/src/codec.rs` validates `max_message_bytes`, `max_value_bytes`, `cluster_id`, `msg_count` (`1..=256`), and pre-allocation counts (`Reader::checked_count`) before allocating, counting malformed or unknown-cluster packets in `Metrics::messages_rejected`.
- `examples/kv-tokio/src/peer_io/mod.rs` (`FrameSlab`) caps incoming frames at `MAX_FRAME` (`64 MiB`) and allocates incrementally from `64 KiB` instead of reserving from untrusted length prefixes.

## Reporting a vulnerability

Do not open a public GitHub issue for an unpatched security vulnerability, safety violation, or parser panic vector.
Report it privately through GitHub Security Advisories at [`https://github.com/dyxushuai/quepaxa/security/advisories/new`](https://github.com/dyxushuai/quepaxa/security/advisories/new) with the affected crate version, commit SHA, reproduction input or seed, and impact summary.
