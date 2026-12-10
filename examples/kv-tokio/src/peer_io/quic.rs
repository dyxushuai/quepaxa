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
use tokio::sync::mpsc::{self as tmpsc, Sender};
use tokio::sync::{Mutex, Semaphore};

use super::lane::{Lane, LaneStream, run_bulk_lane, run_frame_lane, within_stall};
use super::router::{InboundRouter, InboundSink};
use super::tls::{TlsConfig, peer_certs_match_node_id, tls_server_name};
use super::{
    BULK_QUEUE, DATA_QUEUE, DialMode, FramePacing, FrameSlab, HI_DATA_QUEUE, HI_QUEUE,
    MAX_INBOUND_PEER_CONNS, MSG_QUEUE, PEER_IDLE_READ_TIMEOUT, PEER_PRE_AUTH_TIMEOUT, PeerFrame, PeerLink,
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

#[cfg(all(test, not(feature = "shuttle")))]
pub(super) async fn test_run_quic_lane(
    endpoint: &Endpoint,
    client_cfg: &ClientConfig,
    tls: &TlsConfig,
    addr: SocketAddr,
    rx: tmpsc::Receiver<PeerFrame>,
) {
    let conn = new_peer_conn(endpoint, client_cfg, tls, 1, addr);
    run_frame_lane(
        QuicLane { me: 0, role: StreamRole::QuicControl, peer: conn },
        PriorityRx::new(None, rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    )
    .await;
}

fn new_peer_conn(
    endpoint: &Endpoint,
    client_cfg: &ClientConfig,
    tls: &TlsConfig,
    peer_id: u32,
    addr: SocketAddr,
) -> Arc<PeerConn> {
    let server_name = match tls_server_name(tls, addr) {
        rustls::pki_types::ServerName::DnsName(d) => d.as_ref().to_owned(),
        rustls::pki_types::ServerName::IpAddress(ip) => std::net::IpAddr::from(ip).to_string(),
        _ => addr.ip().to_string(),
    };
    Arc::new(PeerConn {
        endpoint: endpoint.clone(),
        client_cfg: client_cfg.clone(),
        peer_id,
        addr,
        server_name,
        state: Mutex::default(),
    })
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

struct QuicLane {
    me: u32,
    role: StreamRole,
    peer: Arc<PeerConn>,
}

struct QuicLaneStream {
    writer: QuicRoleWriter<Prefaced>,
    peer: Arc<PeerConn>,
    gen_id: u64,
}

impl Lane for QuicLane {
    type Stream = QuicLaneStream;

    async fn connect(&mut self) -> Option<Self::Stream> {
        let (gen_id, conn) = self.peer.get_or_connect().await.ok()?;
        let Some(unprefaced) = QuicRoleWriter::open(&conn, self.role).await else {
            self.peer.invalidate(gen_id).await;
            return None;
        };
        let Some(writer) = unprefaced.send_preface(self.me).await else {
            self.peer.invalidate(gen_id).await;
            return None;
        };
        Some(QuicLaneStream { writer, peer: Arc::clone(&self.peer), gen_id })
    }
}

impl LaneStream for QuicLaneStream {
    async fn send_unpaced_batch(&mut self, batch: &[PeerFrame]) -> bool {
        let mut chunks = Vec::with_capacity(batch.len() * 3);
        for frame in batch {
            chunks.push(Bytes::copy_from_slice(&frame.wire_header()));
            let (head, tail) = frame.as_bytes_parts();
            if !head.is_empty() {
                chunks.push(head);
            }
            if !tail.is_empty() {
                chunks.push(tail);
            }
        }
        write_chunks_stalled(&mut self.writer.stream, &mut chunks).await
    }

    async fn write_header(&mut self, hdr: &[u8]) -> bool {
        write_chunks_stalled(&mut self.writer.stream, &mut [Bytes::copy_from_slice(hdr)]).await
    }

    async fn write_paced_chunk(&mut self, chunk: Bytes) -> bool {
        write_chunks_stalled(&mut self.writer.stream, &mut [chunk]).await
    }

    async fn flush(&mut self) -> bool {
        within_stall(async { Ok(()) }).await
    }

    fn finish(self) {
        self.writer.finish();
    }

    async fn abandon(self) {
        self.writer.abandon(&self.peer, self.gen_id).await;
    }
}

fn spawn_peer_link(me: u32, peer: Arc<PeerConn>) -> PeerLink {
    let (hi_ctrl, hi_ctrl_rx) = tmpsc::channel(HI_QUEUE);
    let (ctrl, ctrl_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(run_frame_lane(
        QuicLane { me, role: StreamRole::QuicControl, peer: peer.clone() },
        PriorityRx::new(Some(hi_ctrl_rx), ctrl_rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    let (hi_msgs, hi_msgs_rx) = tmpsc::channel(HI_QUEUE);
    let (msgs, msgs_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(run_frame_lane(
        QuicLane { me, role: StreamRole::QuicConsensus, peer: peer.clone() },
        PriorityRx::new(Some(hi_msgs_rx), msgs_rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    let (hi_data, hi_data_rx) = tmpsc::channel(HI_DATA_QUEUE);
    let (data, data_rx) = tmpsc::channel(DATA_QUEUE);
    tokio::spawn(run_frame_lane(
        QuicLane { me, role: StreamRole::QuicBulk, peer: peer.clone() },
        PriorityRx::new(Some(hi_data_rx), data_rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    let (bulk, bulk_rx) = tmpsc::channel(BULK_QUEUE);
    tokio::spawn(run_bulk_lane(QuicLane { me, role: StreamRole::QuicSnapshot, peer }, bulk_rx));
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
        let conn = new_peer_conn(endpoint, client_cfg, tls, id, addr);
        peers.insert(id, spawn_peer_link(me, conn));
    }
    peers
}

async fn handle_uni_stream<S: InboundSink>(conn: Connection, mut recv: RecvStream, sink: Arc<S>) {
    let mut hdr = [0u8; QXTP_LEN + 4];
    let Ok(Ok(_)) = tokio::time::timeout(PEER_PRE_AUTH_TIMEOUT, recv.read_exact(&mut hdr)).await else {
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
            && !sink.deliver(from, frame).await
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
    spawn_quic_inbound_sink(endpoint, router);
}

/// Accepts incoming QUIC peer connections and unidirectional streams into `sink` (K7, K15).
pub fn spawn_quic_inbound_sink<S: InboundSink>(endpoint: Endpoint, sink: S) {
    let sink = Arc::new(sink);
    let conn_cap = Arc::new(Semaphore::new(MAX_INBOUND_PEER_CONNS));
    tokio::spawn(async move {
        while let Some(incoming) = endpoint.accept().await {
            let Ok(permit) = conn_cap.clone().try_acquire_owned() else {
                incoming.refuse();
                continue;
            };
            let sink = Arc::clone(&sink);
            tokio::spawn(async move {
                let _permit = permit;
                let Ok(conn) = incoming.await else { return };
                while let Ok(recv) = conn.accept_uni().await {
                    tokio::spawn(handle_uni_stream(conn.clone(), recv, Arc::clone(&sink)));
                }
            });
        }
    });
}
