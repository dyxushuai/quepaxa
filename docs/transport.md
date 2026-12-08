# Reference transport and storage (`examples/kv-tokio`)

This reference documents the dual-transport network layer and write-ahead log in `examples/kv-tokio`. It covers the boundary with the `quepaxa` core crate, the TCP and QUIC wire conventions, TLS 1.3 mutual authentication, and vectored disk writes.

## Core boundary

`crates/quepaxa` is `#![no_std]` (`alloc` only), sans-IO, and depends only on `bytes`. `Replica` does not own threads, sockets, files, or clocks, and it contains no connection or capability negotiation state machine.

`Replica` emits `Action::Send(Outbound { to, frame })` and `Action::Persist { id, records, then, replace }`, where `frame` and each record in `records` are 2-segment `Frame { head: Bytes, tail: Bytes }` values. `Outbound::class` inspects the Wire v5 header flags (bits `2..3`) to classify each outbound frame as `OutboundClass::Control`, `OutboundClass::Consensus`, or `OutboundClass::Bulk`.

Multi-group hosts route incoming packets without decoding message bodies by calling `quepaxa::peek_header(bytes: &[u8]) -> Option<PacketHeader>` (which reads the fixed 50-byte Wire v5 header including `cluster_id` at bytes `[8..24]`) and comparing against `Replica::wire_cluster_id`. `ShardRouter::dispatch` routes inbound frames via non-blocking `try_send` so a full shard channel drops inbound frames instead of head-of-line blocking sibling shards.

## Peer queues and framing

`PeerLink` (`examples/kv-tokio/src/peer_io/link.rs`) gives each remote peer bounded MPSC queues with high-priority reservations (`HI_QUEUE = 1024`, `HI_DATA_QUEUE = 32`) for `GroupPriority::High` groups so bulk or noisy-neighbor traffic does not block consensus messages:

| Queue | Capacity | `FramePacing` | Traffic |
|---|---|---|---|
| `ctrl` | `MSG_QUEUE` (`4096`) | `Unpaced` | `OutboundClass::Control` |
| `msgs` | `MSG_QUEUE` (`4096`) | `Unpaced` | `OutboundClass::Consensus`, `PeerFrame::SnapshotRequest`, `PeerFrame::GroupSnapshotRequest` |
| `data` | `DATA_QUEUE` (`64`) | `Unpaced` | `OutboundClass::Bulk` (`Data`, `Entries`) |
| `bulk` | `BULK_QUEUE` (`1`) | `Paced` | `PeerFrame::Snapshot`, `PeerFrame::GroupSnapshot`, `PeerFrame::GroupSnapshotChunk` |

`Peers::send` and `Peers::send_outbound` use `try_send` and drop frames when a peer queue is full rather than blocking the `Replica` event loop.

Each frame on the wire carries `[len: u32 LE][kind: u8][payload]`:
- `0`: `PeerFrame::Msg(Frame)`
- `1`: `PeerFrame::SnapshotRequest`
- `2`: `PeerFrame::Snapshot(Bytes)`
- `3`: `PeerFrame::GroupSnapshotRequest { cluster_id: [u8; 16], slot: u64 }`
- `4`: `PeerFrame::GroupSnapshot { cluster_id: [u8; 16], data: Bytes }`
- `5`: `PeerFrame::GroupSnapshotChunk { cluster_id: [u8; 16], through: u64, offset: u64, total_len: u64, data: Bytes }`

Maximum accepted frame size is `MAX_FRAME` (`64 MiB`); multi-group snapshots larger than `SNAPSHOT_CHUNK_BYTES` (`4 MiB`) stream over `PeerFrame::GroupSnapshotChunk` decoupled from `MAX_FRAME`.

## Zero-RTT ALPN and `QXTP` preface

Both TCP with mTLS and QUIC authenticate peers and validate stream roles with zero extra round trips before any frame arrives.

### TLS 1.3 ALPN

`examples/kv-tokio/src/peer_io/tls.rs` configures both `rustls::ServerConfig` and `rustls::ClientConfig` with TLS 1.3, `max_early_data_size = 0`, mutual client certificate verification (`WebPkiClientVerifier`), and ALPN protocol `b"quepaxa-transport/1"` (`peer_io::ALPN`). Peers without a matching ALPN fail during the TLS 1.3 handshake before opening streams or sending frames.

### Unidirectional 8-byte `QXTP` preface

At the start of every TCP connection and every QUIC unidirectional stream, the sender immediately writes an 8-byte little-endian preface (`peer_io::encode_preface`) with no round-trip wait:

```text
+---+---+---+---+-----------+------+-------------+
| 0 | 1 | 2 | 3 |     4     |  5   |    6..8     |
+---+---+---+---+-----------+------+-------------+
| Q | X | T | P | proto_ver | role |  flags (LE) |
+---+---+---+---+-----------+------+-------------+
```

- `magic`: `*b"QXTP"`
- `proto_ver`: `1` (`QXTP_VERSION`)
- `role`: `0` (`TcpPeer`), `1` (`QuicControl`), `2` (`QuicConsensus`), `3` (`QuicBulk`), `4` (`QuicSnapshot`)
- `flags`: `0` (reserved; `u16` little-endian)

TCP connections send the 8-byte `QXTP` preface (`role = 0`) followed by a length-prefixed 4-byte `from: u32 LE` hello frame (`[len=4][from]`). QUIC unidirectional streams send the 8-byte `QXTP` preface (`role = 1..=4`) followed directly by `from: u32 LE` (12 bytes total). Receivers validate `magic`, `proto_ver`, and the expected `role` (`TcpPeer` on TCP; `1..=4` on QUIC) and close the connection immediately on mismatch.

## TCP and mTLS transport

`examples/kv-tokio/src/peer_io/tcp.rs` opens four lazy TCP connections per peer (`DialMode::Lazy`), dialing on the first queued frame and reconnecting with exponential backoff from `MIN_BACKOFF` (`100 ms`) to `MAX_BACKOFF` (`1 s`).

- **Vectored writes.** `send_unpaced_batch` drains up to `MAX_BATCH_FRAMES` (`64`) frames or `MAX_BATCH_BYTES` (`256 KiB`) per write cycle and submits `[len: u32 LE][kind: u8]` headers plus each `Frame`'s `head()` and `tail()` slices through `AsyncWriteExt::write_vectored` (`IoSlice`) with zero payload copies. Each write call must make forward progress within `STALL` (`2 s`).
- **Paced snapshots.** `send_paced_frame` writes `PeerFrame::Snapshot` in `BULK_CHUNK` (`32 KiB`) slices, each subject to `STALL`, so a slow link does not stall consensus queues.
- **Bounded slab reader.** `FrameSlab` (`examples/kv-tokio/src/peer_io/mod.rs`) starts at `INITIAL_SLAB` (`64 KiB`), never reserves memory from an untrusted length prefix, reserves at most `need.min(INITIAL_SLAB)` as bytes arrive from `read_buf`, slices completed frames with `split_to(len).freeze()`, and resets capacity back to `INITIAL_SLAB` once drained after any frame exceeding `SHRINK_THRESHOLD` (`256 KiB`).
- **Inbound connection cap and idle timeout.** Inbound TCP and QUIC peer listeners bound concurrent connections via `MAX_INBOUND_PEER_CONNS` (`256`) and close inactive inbound peer streams after `PEER_IDLE_READ_TIMEOUT` (`60 s`).
- **mTLS configuration and `NodeId` SAN URI binding.** Plaintext TCP is the default (`TlsMode::Disabled`). When mTLS is enabled, both outbound dialing and inbound hello handling verify that the peer leaf certificate carries the X.509 `SubjectAltName` URI `urn:quepaxa:node:<id>` matching the expected or declared `NodeId` (`peer_certs_match_node_id`). Pass `--tls-ca`, `--tls-cert`, and `--tls-key` for production mTLS credentials (`TlsMode::Custom`). The deterministic dev PKI (`--tls-self-signed`, `TlsMode::SelfSigned`) is gated behind the `insecure-dev-tls` Cargo feature and is never compiled or enabled by default.

## QUIC transport

Select QUIC via `--transport quic`. QUIC requires explicit mTLS credentials (`--tls-ca`, `--tls-cert`, and `--tls-key`, or `--tls-self-signed` when built with `insecure-dev-tls`): `quic_tls_config` rejects `TlsMode::Disabled` with no silent fallback to dev credentials.

`examples/kv-tokio/src/peer_io/quic.rs` maintains one `quinn::Connection` per peer (`keep_alive_interval = 5 s`, `max_idle_timeout = 30 s`) and spawns four unidirectional stream senders (`QuicControl`, `QuicConsensus`, `QuicBulk`, `QuicSnapshot`), isolating `Control`, `Consensus`, `Bulk`, and `Snapshot` traffic from cross-stream head-of-line blocking under packet loss.

Unpaced QUIC sends pass `[header_bytes, frame.head_bytes().clone(), frame.tail_bytes().clone()]` to `SendStream::write_chunks` with zero payload copy. Paced snapshots slice `Bytes` into `BULK_CHUNK` (`32 KiB`) chunks. Incoming streams are read through `FrameSlab` and routed to `Ev::Peer { from, frame }`.

## Negotiating future transport capabilities

Optional transport capabilities such as frame compression (for example zstd or lz4) or QUIC `DATAGRAM` frames for probes can be negotiated inside `examples/kv-tokio/src/peer_io` with zero changes to `crates/quepaxa`:

1. **ALPN selection.** Advertise ordered ALPN tokens (for example `quepaxa-transport/2` before `quepaxa-transport/1`) in `rustls::ClientConfig::alpn_protocols` and `rustls::ServerConfig::alpn_protocols` so TLS 1.3 picks the highest shared capability profile during the initial handshake.
2. **`QXTP` preface flags.** Assign bits in the `flags: u16 LE` field of the 8-byte `QXTP` preface to announce per-stream options (such as compressed `PeerFrame` payloads or `DATAGRAM` channel readiness) without an extra round trip, decoding back to `Frame` before passing `Input::Message` to `Replica`.

## Vectored write-ahead log

For single-group runs, `examples/kv-tokio/src/storage.rs` implements `Log::append(&mut self, records: &[Frame])` and `Log::replace(&mut self, records: &[Frame])` using `[len: u32 LE][len_crc32: u32 LE][data_crc32: u32 LE][record bytes]`. For multi-group runs, `examples/kv-tokio/src/wal/` implements `WalEngine` over segmented `QWAL` v1 files (`wal-<seq:016>.seg`) and atomic `tombstones.bin` (`QTMB` v1) via `VectoredSyncBackend` and Linux `IoUringBackend` (`AutoWalBackend`). See [docs/durability.md](durability.md) and [docs/formats.md](formats.md) for layout and torn-tail recovery rules.
