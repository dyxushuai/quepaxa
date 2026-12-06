//! QUIC peer transport (`quinn`, TLS 1.3): 1 connection per peer with 4 unidirectional
//! streams (`Control`, `Consensus`, `Bulk`, `Snapshot`), zero-copy `write_chunks`, and
//! bounded `BytesMut` slab reading.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{ClientConfig, Connection, Endpoint, RecvStream, SendStream, ServerConfig, TransportConfig};
use tokio::sync::Mutex;
use tokio::sync::mpsc::{self as tmpsc, Receiver, Sender};

use super::tls::{TlsConfig, tls_server_name};
use super::{
    BULK_CHUNK, BULK_QUEUE, DATA_QUEUE, FramePacing, FrameSlab, MAX_BACKOFF, MIN_BACKOFF, MSG_QUEUE,
    PeerFrame, PeerLink, Peers, QXTP_LEN, STALL, StreamRole, decode_preface, encode_preface,
};
use crate::node::Ev;

fn transport_config() -> TransportConfig {
    let mut cfg = TransportConfig::default();
    cfg.keep_alive_interval(Some(Duration::from_secs(5)));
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
    server_cfg.transport_config(Arc::new(transport_config()));

    let quic_client =
        QuicClientConfig::try_from(tls.client.clone()).map_err(|e| format!("QUIC client TLS config: {e}"))?;
    let mut client_cfg = ClientConfig::new(Arc::new(quic_client));
    client_cfg.transport_config(Arc::new(transport_config()));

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

async fn open_role_stream(conn: &Connection, role: StreamRole, me: u32) -> io::Result<SendStream> {
    let mut send = conn.open_uni().await.map_err(|e| io::Error::other(format!("open_uni: {e}")))?;
    let mut header = [0u8; QXTP_LEN + 4];
    header[..QXTP_LEN].copy_from_slice(&encode_preface(role));
    header[QXTP_LEN..].copy_from_slice(&me.to_le_bytes());
    tokio::time::timeout(STALL, send.write_chunk(Bytes::copy_from_slice(&header)))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "QUIC preface stall"))?
        .map_err(|e| io::Error::other(format!("QUIC preface write: {e}")))?;
    Ok(send)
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
    mut rx: Receiver<PeerFrame>,
) {
    let mut pending: Option<PeerFrame> = None;
    let mut backoff = MIN_BACKOFF;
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
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
            continue;
        };
        let Ok(mut send) = open_role_stream(&conn, role, me).await else {
            peer.invalidate(gen_id).await;
            pending = Some(first);
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
            continue;
        };
        if !send_quic_frame(&mut send, &first, pacing).await {
            if matches!(role, StreamRole::QuicSnapshot | StreamRole::QuicBulk) {
                let _ = send.reset(0u32.into());
            } else {
                peer.invalidate(gen_id).await;
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
            continue;
        }
        backoff = MIN_BACKOFF;
        loop {
            let Some(frame) = rx.recv().await else {
                let _ = send.finish();
                return;
            };
            if !send_quic_frame(&mut send, &frame, pacing).await {
                if matches!(role, StreamRole::QuicSnapshot | StreamRole::QuicBulk) {
                    let _ = send.reset(0u32.into());
                } else {
                    peer.invalidate(gen_id).await;
                }
                break;
            }
        }
    }
}

fn spawn_peer_link(me: u32, peer: Arc<PeerConn>) -> PeerLink {
    let (ctrl, ctrl_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(stream_sender(me, StreamRole::QuicControl, FramePacing::Unpaced, peer.clone(), ctrl_rx));
    let (msgs, msgs_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(stream_sender(me, StreamRole::QuicConsensus, FramePacing::Unpaced, peer.clone(), msgs_rx));
    let (data, data_rx) = tmpsc::channel(DATA_QUEUE);
    tokio::spawn(stream_sender(me, StreamRole::QuicBulk, FramePacing::Unpaced, peer.clone(), data_rx));
    let (bulk, bulk_rx) = tmpsc::channel(BULK_QUEUE);
    tokio::spawn(stream_sender(me, StreamRole::QuicSnapshot, FramePacing::Paced, peer, bulk_rx));
    PeerLink::new(ctrl, msgs, data, bulk)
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
            addr,
            server_name,
            state: Mutex::default(),
        });
        peers.insert(id, spawn_peer_link(me, conn));
    }
    peers
}

async fn handle_uni_stream(conn: Connection, mut recv: RecvStream, events: Sender<Ev>) {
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
    let mut slab = FrameSlab::new();
    while let Ok(frame) = slab.read_frame(&mut recv).await {
        if let Some(frame) = PeerFrame::decode(frame)
            && events.send(Ev::Peer { from, frame }).await.is_err()
        {
            return;
        }
    }
}

/// Accepts incoming QUIC peer connections and unidirectional streams into `events`.
pub fn spawn_quic_inbound(endpoint: Endpoint, events: Sender<Ev>) {
    tokio::spawn(async move {
        while let Some(incoming) = endpoint.accept().await {
            let events = events.clone();
            tokio::spawn(async move {
                let Ok(conn) = incoming.await else { return };
                while let Ok(recv) = conn.accept_uni().await {
                    tokio::spawn(handle_uni_stream(conn.clone(), recv, events.clone()));
                }
            });
        }
    });
}
