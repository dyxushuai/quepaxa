# peer_io

## Overview
Peer-to-peer transport and framing layer for `kv-tokio`: length-prefixed `PeerFrame` encoding, `QXTP` stream prefaces, 4-class bounded QoS queues (`ctrl`, `msgs`, `data`, `bulk`), zero-copy `FrameSlab` reading, zero-copy `ShardRouter`, and TCP / mTLS-over-TCP / QUIC (TLS 1.3) adapters.

## Interface
- `mod`: Constants (`MAX_FRAME`, `STALL`, `INITIAL_SLAB`, `MAX_BACKOFF`, `ALPN`, `QXTP_MAGIC`, `QXTP_VERSION`, `QXTP_LEN`), `TransportKind` (`Tcp`, `Quic`), `StreamRole` (`from_byte`, `is_quic`), `encode_preface`, `decode_preface`, `PeerFrame` (`decode`), `PeerLink` (`new`, `send`, `send_outbound`, `send_on`), `Peers` (`insert`, `contains`, `get`, `sent_bytes`, `send`, `send_outbound`, `egress_summary`), `FramePacing`, `DialMode`, `FrameSlab` (`new`, `read_frame`), and re-exported `tcp_peers` / `spawn_tcp_inbound` `[mod.rs:PeerLink]`, `[mod.rs:Peers]`, `[mod.rs:FrameSlab]`.
- `router`: `ShardRouter` (`new`, `target_shard`, `dispatch`), `InboundRouter` (`Single`, `Multi`, `dispatch`), and `send_outbound_batch` `[router.rs:ShardRouter]`, `[router.rs:InboundRouter]`.
- `tcp`: `outbound_with`, `peer_link`, `inbound_routed`, `dial_tcp`, `tcp_peers`, `spawn_tcp_inbound`, and `spawn_tcp_inbound_routed` `[tcp.rs:tcp_peers]`, `[tcp.rs:spawn_tcp_inbound_routed]`.
- `quic`: `bind_endpoint`, `quic_peers`, `spawn_quic_inbound`, and `spawn_quic_inbound_routed` `[quic.rs:bind_endpoint]`, `[quic.rs:quic_peers]`.
- `tls`: `TlsMode` (`Disabled`, `SelfSigned`, `Custom`), `TlsConfig`, `DEV_SERVER_NAME`, `build_tls_config`, `quic_tls_config`, and `tls_server_name` `[tls.rs:build_tls_config]`, `[tls.rs:quic_tls_config]`.

## Invariants
- TCP streams exchange an 8-byte `QXTP` preface (`version = 1`, `StreamRole::TcpPeer`) followed by a length-prefixed 8-byte hello frame `[len: u32 LE = 4][me: u32 LE]`, whereas QUIC unidirectional streams send `[8B QXTP][4B LE me]` unframed before any `PeerFrame` `[mod.rs:encode_preface]`, `[tcp.rs:OutboundStream::send_hello]`, `[tcp.rs:InboundStream::read_hello]`, `[quic.rs:QuicRoleWriter::send_preface]`.
- `PeerLink::send_on` maps `Snapshot`/`GroupSnapshot` to `bulk` (`BULK_QUEUE = 1`, paced in `BULK_CHUNK = 32 KiB` steps), `Control` to `ctrl` (`MSG_QUEUE = 4096`), `Bulk` to `data` (`DATA_QUEUE = 64`), and `Consensus` to `msgs` (`MSG_QUEUE = 4096`) via non-blocking `try_send`, dropping on full queues and recording queued wire bytes in `sent` `[mod.rs:PeerLink::send_on]`.
- `FrameSlab::read_frame` rejects frames `> MAX_FRAME` (64 MiB), never reserves from an untrusted length prefix, and shrinks slabs `> SHRINK_THRESHOLD` (256 KiB) back to `INITIAL_SLAB` (64 KiB) `[mod.rs:FrameSlab::read_frame]`.
- `quic_tls_config` upgrades `TlsMode::Disabled` to `TlsMode::SelfSigned`; all TLS configs enforce TLS 1.3 mTLS (`WebPkiClientVerifier`) with ALPN `quepaxa-transport/1` `[tls.rs:build_rustls_pair]`, `[tls.rs:quic_tls_config]`.
- `ShardRouter::target_shard` routes frames to shard channels using `quepaxa::peek_header` or `cluster_id` without decoding message bodies `[router.rs:ShardRouter::target_shard]`.

## Side Effects
- Network & Tasks: Spawns 4 outbound Tokio tasks per peer (lazy-dialing TCP/mTLS connections or unidirectional QUIC streams with `STALL = 2s` write timeouts and exponential `Backoff` up to `MAX_BACKOFF = 1s`) plus inbound accept tasks `[tcp.rs:peer_link]`, `[quic.rs:spawn_peer_link]`, `[tcp.rs:spawn_tcp_inbound_routed]`, `[quic.rs:spawn_quic_inbound_routed]`.
- Crypto & Disk: `tls::build_tls_config` generates deterministic Ed25519 dev PKI certificates (`SelfSigned`) or reads PEM files from disk (`Custom`) `[tls.rs:build_tls_config]`.

## Verification
- Run: `cargo test -p kv-tokio`
