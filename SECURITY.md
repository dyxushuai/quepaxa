# Security policy and threat model

## Threat model scope

QuePaxa implements a crash-recovery consensus protocol based on the QuePaxa SOSP 2023 specification.

- **Tolerated faults.** Crash-stop and crash-recovery failures of up to `f` of `2f + 1` voting members, network packet loss, duplication, reordering, asymmetric partitions, storage failures reported through `Input::StorageFailed`, and torn tail writes during crash recovery.
- **Out of scope.**
  - **Byzantine members.** Replicas with a valid `cluster_id` and `NodeId` are trusted not to forge conflicting votes, corrupt agreed values, or equivocate maliciously.
  - **Witness members.** Vote-only witnesses are not supported.
  - **Core transport authentication.** `crates/quepaxa` and `crates/quepaxa-multi` are sans-IO and perform no TLS or cryptographic peer authentication. Production deployments must isolate cluster peer ports or enable mutual TLS or QUIC peer verification in the host transport.

## Integrity vs. authentication (CRC-32C scope)

Wire v5 packets ([`crates/quepaxa/src/codec.rs`](crates/quepaxa/src/codec.rs)), Durable v4 records ([`crates/quepaxa/src/durable.rs`](crates/quepaxa/src/durable.rs)), CoreState v7 snapshots ([`crates/quepaxa/src/core_state.rs`](crates/quepaxa/src/core_state.rs)), QWAL v1 segments ([`examples/kv-tokio/src/wal/format.rs`](examples/kv-tokio/src/wal/format.rs)), and `tombstones.bin` ([`examples/kv-tokio/src/wal/tombstones.rs`](examples/kv-tokio/src/wal/tombstones.rs)) use Castagnoli CRC-32C checksums.

- **Accidental corruption only.** CRC-32C detects bit flips, torn writes, and framing truncation. It is **not** a cryptographic MAC and provides **no** protection against an active network attacker or forged packets.
- **No substitute for transport authentication.** Always run peer traffic over authenticated mTLS or QUIC in untrusted networks (see [`docs/transport.md`](docs/transport.md)).

## Host transport and admin boundaries (`examples/kv-tokio`)

- **mTLS `NodeId` binding.** In [`examples/kv-tokio/src/peer_io/tls.rs`](examples/kv-tokio/src/peer_io/tls.rs), TLS 1.3 `WebPkiClientVerifier` mutual authentication verifies that the peer leaf certificate carries the X.509 `SubjectAltName` URI `urn:quepaxa:node:<id>` matching the expected peer or declared `QXTP` `NodeId` (`peer_certs_match_node_id`).
- **Feature-gated dev PKI and no silent QUIC fallback.** `--tls-self-signed` (`TlsMode::SelfSigned`, deterministic dev CA) is gated behind `--features insecure-dev-tls` and is omitted from default builds. QUIC (`--transport quic`) rejects `TlsMode::Disabled` with no silent fallback to dev credentials. Never enable `insecure-dev-tls` or `--tls-self-signed` in production.
- **Admin listener and token separation.** Cluster administration commands (`RECONFIGURE`, `LEADERS`, `SPLIT`, `MERGE`) can be isolated onto a dedicated `--admin-listen` socket and protected with `--admin-token` bearer authentication ([`examples/kv-tokio/src/cli_args.rs`](examples/kv-tokio/src/cli_args.rs)).

## Randomness assumptions

`Config::seed: [u8; 32]` keys a per-replica `ChaCha20` keystream ([`crates/quepaxa/src/rng.rs`](crates/quepaxa/src/rng.rs)) to draw unpredictable proposal priorities in `[1, LEADER_PRIORITY - 1]`.

- Liveness under competing proposers relies on peers and network observers being unable to predict priorities.
- Callers must supply 32 bytes from an OS CSPRNG on every start and restart. Never hardcode, zero, or reuse a seed across restarts or replicas.
- `Config`'s `Debug` implementation redacts `seed` as `"[redacted]"` to prevent accidental log exposure.

## Anti-amnesia and durability assumptions

Safety across crashes depends on [ADR 0002](docs/adr/0002-persist-before-send.md), [`docs/durability.md`](docs/durability.md), and [`crates/quepaxa/docs/durability.md`](crates/quepaxa/docs/durability.md):

1. **Persist before send (Scheme A FIFO).** Persist `Action::Persist` / `MultiAction::Persist` batches in strict per-group FIFO order (`fsync` / `fdatasync` plus directory sync on rename) before transmitting `then` messages or feeding `Input::Persisted(id)` / `MultiShard::handle_persisted` (which enforces contiguous `next_persist_id` and returns `OutOfOrderPersist` otherwise).
2. **Atomic checkpoints.** For `replace: true` checkpoints, write a new file, `fsync` it, atomically rename it over the prior log, and `fsync` the parent directory.
3. **Torn-tail vs. mid-log corruption.** Only truncate an incomplete or sector-reordered tail at the end of the active tail log/segment when no valid record/batch follows; halt startup on any sealed-segment or mid-log checksum mismatch.
4. **Explicit bootstrap vs. restart.** Use `Replica::bootstrap` (FFI `QPX_CONFIG_BOOTSTRAP=1` with `n_records == 0`, host `--bootstrap` on an empty data directory) only for initial genesis. `Replica::new`, `QPX_CONFIG_BOOTSTRAP=0`, and non-`--bootstrap` host restarts reject empty storage to block silent amnesia restarts after disk replacement or directory loss; conversely, `--bootstrap` and `QPX_CONFIG_BOOTSTRAP=1` reject non-empty storage so a stale flag cannot mask durable records. Rejoin a lost `NodeId` under a fresh id via `Replica::propose_reconfiguration`.
5. **Incarnation regression rejection.** Replicas track `peer_incarnations` seeded from durable `Dedup` state and reject incoming Wire v5 packets whose `from_incarnation` regresses below the highest authenticated incarnation seen from that known sender (checked only after Wire v5 CRC-32C, `wire_cluster_id`, and known-sender verification).
6. **Fail-stop on storage error.** Report any write or sync failure via `Input::StorageFailed` / `MultiShard::handle_storage_failed` so the replica fences itself and stops emitting protocol messages.

## Untrusted input and resource bounds

- `crates/quepaxa/src/codec.rs` validates Wire v5 CRC-32C, `max_message_bytes`, `max_value_bytes`, `wire_cluster_id`, `msg_count` (`1..=256`), `Schedule::decode` bounds (`history_len <= LAG + 1`, no `epoch == 0 && epoch_from > 0`), and pre-allocation counts (`Reader::checked_count`) before allocating, counting rejected packets in `Metrics::messages_rejected`.
- `crates/quepaxa/src/content.rs` validates `DataId.origin` against cluster members, enforces a global unpinned byte cap, bounds `Custody::parked` and `Replica::unresolved` to the active window, and enforces `Config::max_outstanding_bytes` on admission and forwarding.
- `examples/kv-tokio` bounds `FrameSlab` (`MAX_FRAME = 64 MiB`, `INITIAL_SLAB = 64 KiB`), caps concurrent inbound peer connections (`MAX_INBOUND_PEER_CONNS = 256`), enforces `PEER_IDLE_READ_TIMEOUT` (`60 s`), and uses non-blocking `ShardRouter::dispatch` (`try_send`) to isolate slow shards.

## Reporting a vulnerability

Do not open a public GitHub issue for an unpatched security vulnerability, safety violation, or parser panic vector.
Report it privately through GitHub Security Advisories at [`https://github.com/dyxushuai/quepaxa/security/advisories/new`](https://github.com/dyxushuai/quepaxa/security/advisories/new) with the affected crate version, commit SHA, reproduction input or seed, and impact summary.
