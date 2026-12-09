# peer_io

## Overview
Peer-to-peer transport and framing layer for `kv-tokio`: length-prefixed `PeerFrame` encoding, `QXTP` stream prefaces, 4-class bounded QoS queues (`ctrl`, `msgs`, `data`, `bulk`), zero-copy `FrameSlab` reading, zero-copy `ShardRouter`, and TCP / mTLS-over-TCP / QUIC (TLS 1.3) adapters.

## Interface
- `mod`: Constants (`MAX_FRAME`, `SNAPSHOT_CHUNK_BYTES = 4 MiB`, `STALL = 2 s`, `INITIAL_SLAB`, `MAX_BACKOFF`, `MAX_INBOUND_PEER_CONNS = 256`, `PEER_IDLE_READ_TIMEOUT = 60 s`, `MSG_QUEUE = 4096`, `DATA_QUEUE = 64`, `BULK_QUEUE = 4`, `HI_QUEUE = 1024`, `HI_DATA_QUEUE = 32`, `ALPN`, `QXTP_MAGIC`, `QXTP_VERSION`, `QXTP_LEN`), `TransportKind` (`Tcp`, `Quic`), `StreamRole` (`from_byte`, `is_quic`), `encode_preface`, `decode_preface`, `PeerFrame` (`Msg`, `SnapshotRequest`, `Snapshot`, `GroupSnapshotRequest`, `GroupSnapshot`, `GroupSnapshotChunk`, `decode`), `FramePacing`, `DialMode`, `FrameSlab` (`new`, `read_frame`), and re-exports from `link` and `tcp_net` `[mod.rs:PeerFrame]`, `[mod.rs:FrameSlab]`.
- `link`: `BulkPermitGuard`, `BulkPayload` (`Single`, `Chunked`), `BulkItem`, `PriorityRx`, `PeerLink` (`new`, `send`, `send_outbound`, `send_on`, `send_on_priority`, `send_bulk_tracked`, `send_bulk_chunks_tracked`), and `Peers` (`insert`, `contains`, `get`, `sent_bytes`, `send`, `send_outbound`, `egress_summary`) `[link.rs:PeerLink]`, `[link.rs:Peers]`.
- `router`: `ShardRouter` (`new`, `target_shard`, `dispatch`, `dropped_inbound`), `InboundRouter` (`Single`, `Multi`, `dispatch`), and `send_outbound_batch` `[router.rs:ShardRouter]`, `[router.rs:InboundRouter]`.
- `tcp`: `outbound_with`, `peer_link`, `inbound_routed`, `inbound_routed_checked` `[tcp.rs:peer_link]`, `[tcp.rs:inbound_routed_checked]`.
- `tcp_net`: `dial_tcp`, `tcp_peers`, `spawn_tcp_inbound`, `spawn_tcp_inbound_routed`, and `spawn_turmoil_inbound` / `spawn_turmoil_inbound_routed` `[tcp_net.rs:tcp_peers]`, `[tcp_net.rs:spawn_tcp_inbound_routed]`.
- `quic`: `bind_endpoint`, `quic_peers`, `spawn_quic_inbound`, and `spawn_quic_inbound_routed` `[quic.rs:bind_endpoint]`, `[quic.rs:quic_peers]`.
- `tls`: `NODE_SAN_URI_PREFIX`, `node_san_uri`, `peer_certs_match_node_id`, `cert_matches_node_id`, `TlsMode` (`Disabled`, `Custom`, and `SelfSigned` under `insecure-dev-tls`), `TlsConfig`, `DEV_SERVER_NAME` (under `insecure-dev-tls`), `build_tls_config_for_node`, `quic_tls_config`, and `tls_server_name` `[tls.rs:build_tls_config_for_node]`, `[tls.rs:quic_tls_config]`.

## Invariants
- TCP streams exchange an 8-byte `QXTP` preface (`version = 1`, `StreamRole::TcpPeer`) followed by a length-prefixed 8-byte hello frame `[len: u32 LE = 4][me: u32 LE]`, whereas QUIC unidirectional streams send `[8B QXTP][4B LE me]` unframed before any `PeerFrame` `[mod.rs:encode_preface]`, `[tcp.rs:OutboundStream::send_hello]`, `[tcp.rs:InboundStream::read_hello]`, `[quic.rs:QuicRoleWriter::send_preface]`.
- `PeerLink::send_on` / `send_on_priority` map `Snapshot`/`GroupSnapshot`/`GroupSnapshotChunk` to `bulk` (`BULK_QUEUE = 4`, paced in `BULK_CHUNK = 32 KiB` steps), `Control` to `ctrl` (`MSG_QUEUE = 4096`), `Bulk` to `data` (`DATA_QUEUE = 64`), and `Consensus` to `msgs` (`MSG_QUEUE = 4096`), with reserved high-priority queues (`HI_QUEUE = 1024`, `HI_DATA_QUEUE = 32`) for `GroupPriority::High`, via non-blocking `try_send` `[link.rs:PeerLink::send_on_priority]`, `[mod.rs:BULK_QUEUE]`.
- Guarded `BulkItem` snapshot transfers release their `BulkPermitGuard` when connect, preface, or write fails so an unreachable peer cannot starve healthy snapshot peers `[tcp.rs:outbound_bulk_tracked]`, `[quic.rs:snapshot_stream_sender]`.
- `FrameSlab::read_frame` rejects frames `> MAX_FRAME` (64 MiB), never reserves from an untrusted length prefix, and shrinks slabs `> SHRINK_THRESHOLD` (256 KiB) back to `INITIAL_SLAB` (64 KiB) `[mod.rs:FrameSlab::read_frame]`.
- `quic_tls_config` rejects `TlsMode::Disabled` with an error; `TlsMode::SelfSigned` is gated behind the `insecure-dev-tls` feature. All TLS configs enforce TLS 1.3 mTLS (`WebPkiClientVerifier`) with ALPN `quepaxa-transport/1` and leaf certificate SAN URI `urn:quepaxa:node:<id>` verification `[tls.rs:build_rustls_pair]`, `[tls.rs:quic_tls_config]`, `[tls.rs:cert_matches_node_id]`.
- `ShardRouter::dispatch` routes frames via non-blocking `try_send` using `quepaxa::peek_header` or `cluster_id` without decoding message bodies, counting drops in `dropped_inbound` so one full shard never stalls siblings `[router.rs:ShardRouter::dispatch]`, `[router.rs:ShardRouter::dropped_inbound]`.

## Side Effects
- Network & Tasks: Spawns 4 outbound Tokio tasks per peer (lazy-dialing TCP/mTLS connections or unidirectional QUIC streams with `STALL = 2 s` write timeouts and exponential `Backoff` up to `MAX_BACKOFF = 1 s`) plus inbound accept tasks capped at `MAX_INBOUND_PEER_CONNS` with `PEER_IDLE_READ_TIMEOUT` `[tcp.rs:peer_link]`, `[quic.rs:spawn_peer_link]`, `[tcp_net.rs:spawn_tcp_inbound_routed]`, `[quic.rs:spawn_quic_inbound_routed]`.
- Crypto & Disk: `tls::build_tls_config_for_node` generates deterministic Ed25519 dev PKI certificates (`SelfSigned`, feature `insecure-dev-tls`) or reads and SAN-checks PEM files from disk (`Custom`) `[tls.rs:build_tls_config_for_node]`.

## Verification
- Run: `cargo test -p kv-tokio`
