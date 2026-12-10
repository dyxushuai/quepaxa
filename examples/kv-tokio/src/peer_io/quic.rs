//! QUIC peer transport (`quinn`, TLS 1.3): 1 connection per peer with 4 unidirectional
//! streams (`Control`, `Consensus`, `Bulk`, `Snapshot`), zero-copy `write_chunks`, and
//! bounded `BytesMut` slab reading.

use std::io;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{ClientConfig, Connection, Endpoint, RecvStream, SendStream, ServerConfig, TransportConfig};
use rustls::pki_types::CertificateDer;
use tokio::sync::mpsc::{self as tmpsc, Receiver, Sender};
use tokio::sync::{Mutex, Semaphore};

use super::router::InboundRouter;
use super::tls::{TlsConfig, peer_certs_match_node_id, tls_server_name};
use super::{
    BULK_CHUNK, BULK_QUEUE, Backoff, BulkItem, BulkPayload, DATA_QUEUE, FramePacing, FrameSlab,
    HI_DATA_QUEUE, HI_QUEUE, MAX_INBOUND_PEER_CONNS, MSG_QUEUE, PEER_IDLE_READ_TIMEOUT, PeerFrame, PeerLink,
    Peers, Prefaced, PriorityRx, QXTP_LEN, STALL, StreamRole, Unprefaced, decode_preface, encode_preface,
};
use crate::node::Ev;

fn transport_config(is_client: bool) -> TransportConfig {
    let mut cfg = TransportConfig::default();
    if is_client {
        cfg.keep_alive_interval(Some(Duration::from_secs(5)));
    }
    if let Ok(idle) = Duration::from_secs(30).try_into() {
        cfg.max_idle_timeout(Some(idle));
    }
    cfg
}

/// Builds a [`quinn::Endpoint`] bound to `listen` configured for both server and client mTLS.
pub fn bind_endpoint(listen: SocketAddr, tls: &TlsConfig) -> Result<(Endpoint, ClientConfig), String> {
    let quic_server =
        QuicServerConfig::try_from(tls.server.clone()).map_err(|e| format!("QUIC server TLS config: {e}"))?;
    let mut server_cfg = ServerConfig::with_crypto(Arc::new(quic_server));
    server_cfg.transport_config(Arc::new(transport_config(false)));

    let quic_client =
        QuicClientConfig::try_from(tls.client.clone()).map_err(|e| format!("QUIC client TLS config: {e}"))?;
    let mut client_cfg = ClientConfig::new(Arc::new(quic_client));
    client_cfg.transport_config(Arc::new(transport_config(true)));

    let endpoint = Endpoint::server(server_cfg, listen).map_err(|e| format!("bind QUIC {listen}: {e}"))?;
    Ok((endpoint, client_cfg))
}

#[derive(Default)]
struct ConnState {
    conn: Option<(u64, Connection)>,
    next_gen: u64,
}

struct PeerConn {
    endpoint: Endpoint,
    client_cfg: ClientConfig,
    peer_id: u32,
    addr: SocketAddr,
    server_name: String,
    state: Mutex<ConnState>,
}

impl PeerConn {
    async fn get_or_connect(&self) -> io::Result<(u64, Connection)> {
        let mut guard = self.state.lock().await;
        if let Some((gen_id, conn)) = &guard.conn
            && conn.close_reason().is_none()
        {
            return Ok((*gen_id, conn.clone()));
        }
        guard.conn = None;
        let connecting = self
            .endpoint
            .connect_with(self.client_cfg.clone(), self.addr, &self.server_name)
            .map_err(|e| io::Error::other(format!("QUIC connect: {e}")))?;
        let conn = tokio::time::timeout(STALL, connecting)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "QUIC handshake stall"))?
            .map_err(|e| io::Error::other(format!("QUIC handshake: {e}")))?;
        let certs = conn.peer_identity().and_then(|id| id.downcast::<Vec<CertificateDer<'static>>>().ok());
        if !peer_certs_match_node_id(certs.as_deref().map(|v| &**v), self.peer_id) {
            conn.close(0u32.into(), b"peer cert SAN URI mismatch");
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "peer cert SAN URI mismatch"));
        }
        guard.next_gen += 1;
        let gen_id = guard.next_gen;
        guard.conn = Some((gen_id, conn.clone()));
        Ok((gen_id, conn))
    }

    async fn invalidate(&self, gen_id: u64) {
        let mut guard = self.state.lock().await;
        if let Some((current, conn)) = &guard.conn
            && *current == gen_id
        {
            conn.close(0u32.into(), b"stream stalled");
            guard.conn = None;
        }
    }
}

/// Unidirectional QUIC role writer enforcing `QXTP` role preface + node id before any frame.
struct QuicRoleWriter<S = Unprefaced> {
    stream: SendStream,
    role: StreamRole,
    _state: PhantomData<S>,
}

impl QuicRoleWriter<Unprefaced> {
    async fn open(conn: &Connection, role: StreamRole) -> Option<Self> {
        let stream = conn.open_uni().await.ok()?;
        Some(Self { stream, role, _state: PhantomData })
    }

    async fn send_preface(mut self, me: u32) -> Option<QuicRoleWriter<Prefaced>> {
        let mut header = [0u8; QXTP_LEN + 4];
        header[..QXTP_LEN].copy_from_slice(&encode_preface(self.role));
        header[QXTP_LEN..].copy_from_slice(&me.to_le_bytes());
        let ok = tokio::time::timeout(STALL, self.stream.write_chunk(Bytes::copy_from_slice(&header)))
            .await
            .is_ok_and(|r| r.is_ok());
        ok.then_some(QuicRoleWriter { stream: self.stream, role: self.role, _state: PhantomData })
    }
}

impl QuicRoleWriter<Prefaced> {
    async fn send_frame(&mut self, frame: &PeerFrame, pacing: FramePacing) -> bool {
        send_quic_frame(&mut self.stream, frame, pacing).await
    }

    fn finish(mut self) {
        let _ = self.stream.finish();
    }

    async fn abandon(mut self, peer: &PeerConn, gen_id: u64) {
        if matches!(self.role, StreamRole::QuicSnapshot | StreamRole::QuicBulk) {
            let _ = self.stream.reset(0u32.into());
        } else {
            peer.invalidate(gen_id).await;
        }
    }
}

async fn write_chunks_stalled(send: &mut SendStream, mut chunks: &mut [Bytes]) -> bool {
    while !chunks.is_empty() {
        while chunks.first().is_some_and(Bytes::is_empty) {
            chunks = &mut chunks[1..];
        }
        if chunks.is_empty() {
            return true;
        }
        match tokio::time::timeout(STALL, send.write_chunks(chunks)).await {
            Ok(Ok(written)) => chunks = &mut chunks[written.chunks..],
            Ok(Err(_)) | Err(_) => return false,
        }
    }
    true
}

async fn send_paced_bytes(send: &mut SendStream, bytes: Bytes) -> bool {
    let mut off = 0;
    while off < bytes.len() {
        let end = (off + BULK_CHUNK).min(bytes.len());
        let chunk = bytes.slice(off..end);
        let started = tokio::time::Instant::now();
        if !write_chunks_stalled(send, &mut [chunk]).await {
            return false;
        }
        tokio::time::sleep(started.elapsed()).await;
        off = end;
    }
    true
}

async fn send_quic_frame(send: &mut SendStream, frame: &PeerFrame, pacing: FramePacing) -> bool {
    let hdr = Bytes::copy_from_slice(&frame.wire_header());
    let (head, tail) = frame.as_bytes_parts();
    if pacing == FramePacing::Unpaced {
        return write_chunks_stalled(send, &mut [hdr, head, tail]).await;
    }
    write_chunks_stalled(send, &mut [hdr]).await
        && send_paced_bytes(send, head).await
        && send_paced_bytes(send, tail).await
}

async fn stream_sender(
    me: u32,
    role: StreamRole,
    pacing: FramePacing,
    peer: Arc<PeerConn>,
    mut rx: PriorityRx,
) {
    let mut pending: Option<PeerFrame> = None;
    let mut backoff = Backoff::new();
    loop {
        let first = match pending.take() {
            Some(f) => f,
            None => match rx.recv().await {
                Some(f) => f,
                None => return,
            },
        };
        let Ok((gen_id, conn)) = peer.get_or_connect().await else {
            pending = Some(first);
            if rx.is_closed() {
                return;
            }
            backoff.sleep_and_step().await;
            continue;
        };
        let Some(unprefaced) = QuicRoleWriter::open(&conn, role).await else {
            peer.invalidate(gen_id).await;
            pending = Some(first);
            backoff.sleep_and_step().await;
            continue;
        };
        let Some(mut writer) = unprefaced.send_preface(me).await else {
            peer.invalidate(gen_id).await;
            pending = Some(first);
            backoff.sleep_and_step().await;
            continue;
        };
        if !writer.send_frame(&first, pacing).await {
            writer.abandon(&peer, gen_id).await;
            backoff.sleep_and_step().await;
            continue;
        }
        backoff.reset();
        loop {
            let Some(frame) = rx.recv().await else {
                writer.finish();
                return;
            };
            if !writer.send_frame(&frame, pacing).await {
                writer.abandon(&peer, gen_id).await;
                break;
            }
        }
    }
}

async fn send_quic_bulk_payload(writer: &mut QuicRoleWriter<Prefaced>, payload: &BulkPayload) -> bool {
    match payload {
        BulkPayload::Frame(frame) => writer.send_frame(frame, FramePacing::Paced).await,
        BulkPayload::Chunked { cluster_id, through, data, chunk_bytes } => {
            let total_len = data.len() as u64;
            let step = (*chunk_bytes).max(1);
            let mut offset = 0usize;
            while offset < data.len() {
                let end = (offset + step).min(data.len());
                let frame = PeerFrame::GroupSnapshotChunk {
                    cluster_id: *cluster_id,
                    through: *through,
                    offset: offset as u64,
                    total_len,
                    data: data.slice(offset..end),
                };
                if !writer.send_frame(&frame, FramePacing::Paced).await {
                    return false;
                }
                offset = end;
            }
            true
        }
    }
}

async fn snapshot_stream_sender(me: u32, peer: Arc<PeerConn>, mut rx: Receiver<BulkItem>) {
    let mut pending: Option<BulkItem> = None;
    let mut backoff = Backoff::new();
    loop {
        let first = match pending.take() {
            Some(item) => item,
            None => match rx.recv().await {
                Some(item) => item,
                None => return,
            },
        };
        let Ok((gen_id, conn)) = peer.get_or_connect().await else {
            if first.guard.is_none() {
                pending = Some(first);
            } else {
                drop(first);
            }
            if rx.is_closed() {
                return;
            }
            backoff.sleep_and_step().await;
            continue;
        };
        let Some(unprefaced) = QuicRoleWriter::open(&conn, StreamRole::QuicSnapshot).await else {
            peer.invalidate(gen_id).await;
            if first.guard.is_none() {
                pending = Some(first);
            } else {
                drop(first);
            }
            backoff.sleep_and_step().await;
            continue;
        };
        let Some(mut writer) = unprefaced.send_preface(me).await else {
            peer.invalidate(gen_id).await;
            if first.guard.is_none() {
                pending = Some(first);
            } else {
                drop(first);
            }
            backoff.sleep_and_step().await;
            continue;
        };
        if !send_quic_bulk_payload(&mut writer, &first.payload).await {
            writer.abandon(&peer, gen_id).await;
            backoff.sleep_and_step().await;
            continue;
        }
        drop(first.guard);
        backoff.reset();
        loop {
            let Some(item) = rx.recv().await else {
                writer.finish();
                return;
            };
            if !send_quic_bulk_payload(&mut writer, &item.payload).await {
                writer.abandon(&peer, gen_id).await;
                break;
            }
            drop(item.guard);
        }
    }
}

fn spawn_peer_link(me: u32, peer: Arc<PeerConn>) -> PeerLink {
    let (hi_ctrl, hi_ctrl_rx) = tmpsc::channel(HI_QUEUE);
    let (ctrl, ctrl_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(stream_sender(
        me,
        StreamRole::QuicControl,
        FramePacing::Unpaced,
        peer.clone(),
        PriorityRx::new(Some(hi_ctrl_rx), ctrl_rx),
    ));
    let (hi_msgs, hi_msgs_rx) = tmpsc::channel(HI_QUEUE);
    let (msgs, msgs_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(stream_sender(
        me,
        StreamRole::QuicConsensus,
        FramePacing::Unpaced,
        peer.clone(),
        PriorityRx::new(Some(hi_msgs_rx), msgs_rx),
    ));
    let (hi_data, hi_data_rx) = tmpsc::channel(HI_DATA_QUEUE);
    let (data, data_rx) = tmpsc::channel(DATA_QUEUE);
    tokio::spawn(stream_sender(
        me,
        StreamRole::QuicBulk,
        FramePacing::Unpaced,
        peer.clone(),
        PriorityRx::new(Some(hi_data_rx), data_rx),
    ));
    let (bulk, bulk_rx) = tmpsc::channel(BULK_QUEUE);
    tokio::spawn(snapshot_stream_sender(me, peer, bulk_rx));
    PeerLink::new_prioritized(hi_ctrl, ctrl, hi_msgs, msgs, hi_data, data, bulk)
}

/// Builds QUIC peer links (1 `quinn::Connection` + 4 uni streams per peer) for `addrs`.
pub fn quic_peers(
    me: u32,
    endpoint: &Endpoint,
    client_cfg: &ClientConfig,
    tls: &TlsConfig,
    addrs: impl IntoIterator<Item = (u32, SocketAddr)>,
) -> Peers {
    let mut peers = Peers::default();
    for (id, addr) in addrs {
        if id == me {
            continue;
        }
        let server_name = match tls_server_name(tls, addr) {
            rustls::pki_types::ServerName::DnsName(d) => d.as_ref().to_owned(),
            rustls::pki_types::ServerName::IpAddress(ip) => std::net::IpAddr::from(ip).to_string(),
            _ => addr.ip().to_string(),
        };
        let conn = Arc::new(PeerConn {
            endpoint: endpoint.clone(),
            client_cfg: client_cfg.clone(),
            peer_id: id,
            addr,
            server_name,
            state: Mutex::default(),
        });
        peers.insert(id, spawn_peer_link(me, conn));
    }
    peers
}

async fn handle_uni_stream(conn: Connection, mut recv: RecvStream, router: InboundRouter) {
    let mut hdr = [0u8; QXTP_LEN + 4];
    let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(5), recv.read_exact(&mut hdr)).await else {
        return;
    };
    let preface: &[u8; QXTP_LEN] = hdr[..QXTP_LEN].try_into().expect("8 bytes");
    let Ok(role) = decode_preface(preface) else {
        conn.close(0u32.into(), b"invalid QXTP preface");
        return;
    };
    if !role.is_quic() {
        conn.close(0u32.into(), b"unexpected QXTP stream role");
        return;
    }
    let from = u32::from_le_bytes(hdr[QXTP_LEN..].try_into().expect("4 bytes"));
    let certs = conn.peer_identity().and_then(|id| id.downcast::<Vec<CertificateDer<'static>>>().ok());
    if !peer_certs_match_node_id(certs.as_deref().map(|v| &**v), from) {
        conn.close(0u32.into(), b"peer cert SAN URI mismatch");
        return;
    }
    let mut slab = FrameSlab::new();
    while let Ok(Ok(frame)) = tokio::time::timeout(PEER_IDLE_READ_TIMEOUT, slab.read_frame(&mut recv)).await {
        if let Some(frame) = PeerFrame::decode(frame)
            && !router.dispatch(from, frame).await
        {
            return;
        }
    }
}

/// Accepts incoming QUIC peer connections and unidirectional streams into `events`.
pub fn spawn_quic_inbound(endpoint: Endpoint, events: Sender<Ev>) {
    spawn_quic_inbound_routed(endpoint, InboundRouter::Single(events));
}

/// Accepts incoming QUIC peer connections and unidirectional streams into `router` (K7, K15).
pub fn spawn_quic_inbound_routed(endpoint: Endpoint, router: InboundRouter) {
    let conn_cap = Arc::new(Semaphore::new(MAX_INBOUND_PEER_CONNS));
    tokio::spawn(async move {
        while let Some(incoming) = endpoint.accept().await {
            let Ok(permit) = conn_cap.clone().try_acquire_owned() else {
                incoming.refuse();
                continue;
            };
            let router = router.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let Ok(conn) = incoming.await else { return };
                while let Ok(recv) = conn.accept_uni().await {
                    tokio::spawn(handle_uni_stream(conn.clone(), recv, router.clone()));
                }
            });
        }
    });
}
