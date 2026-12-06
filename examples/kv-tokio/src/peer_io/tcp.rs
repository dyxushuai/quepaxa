//! TCP (and optional `tokio-rustls` mTLS) peer links with vectored batch writes and
//! bounded `BytesMut` slab reading.

use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::time::Duration;

#[cfg(all(test, not(feature = "shuttle")))]
use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self as tmpsc, Sender};
use tokio_rustls::{TlsAcceptor, TlsConnector};

#[cfg(all(test, not(feature = "shuttle")))]
use super::MAX_FRAME;
use super::tls::{TlsConfig, tls_server_name};
use super::{
    BULK_CHUNK, BULK_QUEUE, DATA_QUEUE, DialMode, FramePacing, FrameSlab, MAX_BACKOFF, MIN_BACKOFF,
    MSG_QUEUE, PeerFrame, PeerLink, Peers, QXTP_LEN, STALL, StreamRole, decode_preface, encode_preface,
};
use crate::node::Ev;

const MAX_BATCH_FRAMES: usize = 64;
const MAX_BATCH_BYTES: usize = 256 << 10;

enum OutboundState {
    /// Idle until the first queued frame arrives (`DialMode::Lazy`).
    Idle,
    /// Ready to dial; carries an unsent frame if dequeued while idle or before handshake.
    Dialing { pending: Option<PeerFrame>, backoff: Duration },
}

/// Reads one length-prefixed frame without reading past its boundary (for tests/handshake).
#[cfg(all(test, not(feature = "shuttle")))]
pub async fn read_frame(s: &mut (impl AsyncRead + Unpin)) -> io::Result<Bytes> {
    let len = s.read_u32_le().await? as usize;
    if len > MAX_FRAME {
        return Err(io::Error::other("frame too large"));
    }
    let mut buf = Vec::new();
    s.take(len as u64).read_to_end(&mut buf).await?;
    if buf.len() != len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(Bytes::from(buf))
}

/// Returns `Some(v)` if `io` finished, successfully, within `STALL`.
async fn within_stall_val<T>(io: impl Future<Output = io::Result<T>>) -> Option<T> {
    tokio::time::timeout(STALL, io).await.ok().and_then(Result::ok)
}

/// Whether `io` finished, successfully, within `STALL`.
async fn within_stall(io: impl Future<Output = io::Result<()>>) -> bool {
    within_stall_val(io).await.is_some()
}

/// Writes all `slices` using `write_vectored`, requiring forward progress within `STALL` on
/// each write call.
async fn write_all_vectored_stalled(
    w: &mut (impl AsyncWrite + Unpin),
    mut slices: &mut [IoSlice<'_>],
) -> bool {
    loop {
        while slices.first().is_some_and(|s| s.is_empty()) {
            slices = &mut slices[1..];
        }
        if slices.is_empty() {
            return true;
        }
        match within_stall_val(w.write_vectored(slices)).await {
            Some(0) | None => return false,
            Some(n) => IoSlice::advance_slices(&mut slices, n),
        }
    }
}

/// Writes the 8-byte `QXTP` preface (`role = 0`) followed immediately by `[4B len=4][4B from]`.
async fn send_hello(w: &mut (impl AsyncWrite + Unpin), me: u32) -> bool {
    let mut hello = [0u8; QXTP_LEN + 8];
    hello[..QXTP_LEN].copy_from_slice(&encode_preface(StreamRole::TcpPeer));
    hello[QXTP_LEN..QXTP_LEN + 4].copy_from_slice(&4u32.to_le_bytes());
    hello[QXTP_LEN + 4..].copy_from_slice(&me.to_le_bytes());
    within_stall(async {
        w.write_all(&hello).await?;
        w.flush().await
    })
    .await
}

async fn send_paced_slice(w: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> bool {
    for chunk in bytes.chunks(BULK_CHUNK) {
        let started = tokio::time::Instant::now();
        if !within_stall(async {
            w.write_all(chunk).await?;
            w.flush().await
        })
        .await
        {
            return false;
        }
        tokio::time::sleep(started.elapsed()).await;
    }
    true
}

async fn send_paced_frame(w: &mut (impl AsyncWrite + Unpin), frame: &PeerFrame) -> bool {
    let hdr = frame.wire_header();
    if !within_stall(w.write_all(&hdr)).await {
        return false;
    }
    let (head, tail) = frame.as_slices();
    send_paced_slice(w, head).await && send_paced_slice(w, tail).await
}

async fn send_unpaced_batch(w: &mut (impl AsyncWrite + Unpin), batch: &[PeerFrame]) -> bool {
    let headers: Vec<[u8; 5]> = batch.iter().map(PeerFrame::wire_header).collect();
    let mut slices = Vec::with_capacity(batch.len() * 3);
    for (hdr, frame) in headers.iter().zip(batch) {
        slices.push(IoSlice::new(hdr));
        let (head, tail) = frame.as_slices();
        if !head.is_empty() {
            slices.push(IoSlice::new(head));
        }
        if !tail.is_empty() {
            slices.push(IoSlice::new(tail));
        }
    }
    write_all_vectored_stalled(w, &mut slices).await && within_stall(w.flush()).await
}

/// Sends a batch starting with `first`, coalescing any already-queued unpaced frames into one
/// vectored write before flushing.
async fn send_batch<S: AsyncWrite + Unpin>(
    w: &mut S,
    rx: &mut tmpsc::Receiver<PeerFrame>,
    first: PeerFrame,
    pacing: FramePacing,
) -> bool {
    if pacing == FramePacing::Paced {
        if !send_paced_frame(w, &first).await {
            return false;
        }
        while let Ok(frame) = rx.try_recv() {
            if !send_paced_frame(w, &frame).await {
                return false;
            }
        }
        return within_stall(w.flush()).await;
    }
    let mut batch = Vec::with_capacity(16);
    let mut total = first.payload_len();
    batch.push(first);
    while batch.len() < MAX_BATCH_FRAMES && total < MAX_BATCH_BYTES {
        let Ok(frame) = rx.try_recv() else { break };
        total += frame.payload_len();
        batch.push(frame);
    }
    send_unpaced_batch(w, &batch).await
}

/// Keeps a connection to `peer`, reconnecting forever with exponential backoff.
#[cfg(all(test, not(feature = "shuttle")))]
pub async fn outbound<S, C>(
    me: u32,
    connect: impl Fn() -> C,
    rx: tmpsc::Receiver<PeerFrame>,
    pacing: FramePacing,
) where
    S: AsyncWrite + Unpin,
    C: Future<Output = io::Result<S>>,
{
    outbound_with(me, connect, rx, pacing, DialMode::Eager).await;
}

/// Keeps a connection to `peer`, optionally waiting until the first queued frame before
/// dialing (`DialMode::Lazy`).
pub async fn outbound_with<S, C>(
    me: u32,
    connect: impl Fn() -> C,
    mut rx: tmpsc::Receiver<PeerFrame>,
    pacing: FramePacing,
    dial: DialMode,
) where
    S: AsyncWrite + Unpin,
    C: Future<Output = io::Result<S>>,
{
    let mut state = match dial {
        DialMode::Lazy => OutboundState::Idle,
        #[cfg(all(test, not(feature = "shuttle")))]
        DialMode::Eager => OutboundState::Dialing { pending: None, backoff: MIN_BACKOFF },
    };
    loop {
        match state {
            OutboundState::Idle => {
                let Some(frame) = rx.recv().await else { return };
                state = OutboundState::Dialing { pending: Some(frame), backoff: MIN_BACKOFF };
            }
            OutboundState::Dialing { mut pending, mut backoff } => {
                if let Ok(Ok(mut w)) = tokio::time::timeout(STALL, connect()).await {
                    let mut ok = send_hello(&mut w, me).await;
                    if ok && let Some(frame) = pending.take() {
                        ok = send_batch(&mut w, &mut rx, frame, pacing).await;
                        if ok {
                            backoff = MIN_BACKOFF;
                        }
                    }
                    if ok {
                        loop {
                            let Some(frame) = rx.recv().await else { return };
                            if !send_batch(&mut w, &mut rx, frame, pacing).await {
                                break;
                            }
                            backoff = MIN_BACKOFF;
                        }
                    }
                }
                if rx.is_closed() {
                    return;
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
                state = match (dial, pending) {
                    (DialMode::Lazy, None) => OutboundState::Idle,
                    (_, pending) => OutboundState::Dialing { pending, backoff },
                };
            }
        }
    }
}

/// Starts four connections to a peer: `ctrl`, `msgs`, `data` unpaced, and `bulk` paced.
pub fn peer_link<S, C>(me: u32, connect: impl Fn() -> C + Clone + Send + 'static) -> PeerLink
where
    S: AsyncWrite + Unpin + Send + 'static,
    C: Future<Output = io::Result<S>> + Send + 'static,
{
    let (ctrl, rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(outbound_with(me, connect.clone(), rx, FramePacing::Unpaced, DialMode::Lazy));
    let (msgs, rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(outbound_with(me, connect.clone(), rx, FramePacing::Unpaced, DialMode::Lazy));
    let (data, rx) = tmpsc::channel(DATA_QUEUE);
    tokio::spawn(outbound_with(me, connect.clone(), rx, FramePacing::Unpaced, DialMode::Lazy));
    let (bulk, rx) = tmpsc::channel(BULK_QUEUE);
    tokio::spawn(outbound_with(me, connect, rx, FramePacing::Paced, DialMode::Lazy));
    PeerLink::new(ctrl, msgs, data, bulk)
}

pub async fn inbound(mut s: impl AsyncRead + Unpin, events: Sender<Ev>) {
    let mut preface = [0u8; QXTP_LEN];
    let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(5), s.read_exact(&mut preface)).await else {
        return;
    };
    if decode_preface(&preface).ok() != Some(StreamRole::TcpPeer) {
        return;
    }
    let mut slab = FrameSlab::new();
    let Ok(Ok(hello)) = tokio::time::timeout(Duration::from_secs(5), slab.read_frame(&mut s)).await else {
        return;
    };
    let Ok(from) = <[u8; 4]>::try_from(&hello[..]).map(u32::from_le_bytes) else { return };
    while let Ok(frame) = slab.read_frame(&mut s).await {
        if let Some(frame) = PeerFrame::decode(frame)
            && events.send(Ev::Peer { from, frame }).await.is_err()
        {
            return;
        }
    }
}

/// Connects to a peer over Tokio TCP with `TCP_NODELAY`.
pub async fn dial_tcp(addr: SocketAddr) -> io::Result<TcpStream> {
    let s = TcpStream::connect(addr).await?;
    let _ = s.set_nodelay(true);
    Ok(s)
}

async fn dial_tcp_tls(
    addr: SocketAddr,
    connector: TlsConnector,
    server_name: rustls::pki_types::ServerName<'static>,
) -> io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let s = dial_tcp(addr).await?;
    connector.connect(server_name, s).await
}

/// Builds Tokio TCP (or mTLS-over-TCP) links for all peers in `addrs`.
pub fn tcp_peers(
    me: u32,
    addrs: impl IntoIterator<Item = (u32, SocketAddr)>,
    tls: Option<&TlsConfig>,
) -> (Peers, Option<SocketAddr>) {
    let mut peers = Peers::default();
    let mut listen = None;
    let connector = tls.map(|t| TlsConnector::from(t.client.clone()));
    for (id, addr) in addrs {
        if id == me {
            listen = Some(addr);
            continue;
        }
        let link = match (tls, &connector) {
            (Some(cfg), Some(conn)) => {
                let conn = conn.clone();
                let sni = tls_server_name(cfg, addr);
                peer_link(me, move || dial_tcp_tls(addr, conn.clone(), sni.clone()))
            }
            _ => peer_link(me, move || dial_tcp(addr)),
        };
        peers.insert(id, link);
    }
    (peers, listen)
}

/// Accepts incoming Tokio TCP (or mTLS-over-TCP) peer connections into `events`.
pub fn spawn_tcp_inbound(listener: TcpListener, events: Sender<Ev>, tls: Option<&TlsConfig>) {
    let acceptor = tls.map(|t| TlsAcceptor::from(t.server.clone()));
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            let _ = s.set_nodelay(true);
            let events = events.clone();
            if let Some(acc) = acceptor.clone() {
                tokio::spawn(async move {
                    if let Ok(tls_stream) = tokio::time::timeout(STALL, acc.accept(s)).await
                        && let Ok(tls_stream) = tls_stream
                    {
                        inbound(tls_stream, events).await;
                    }
                });
            } else {
                tokio::spawn(inbound(s, events));
            }
        }
    });
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `events`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound(listener: turmoil::net::TcpListener, events: Sender<Ev>) {
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            tokio::spawn(inbound(s, events.clone()));
        }
    });
}
