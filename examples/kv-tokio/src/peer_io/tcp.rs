//! TCP (and optional `tokio-rustls` mTLS) peer links with vectored batch writes and
//! bounded `BytesMut` slab reading.

use std::io::{self, IoSlice};
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self as tmpsc, Sender};
use tokio_rustls::{TlsAcceptor, TlsConnector};

#[cfg(all(test, not(feature = "shuttle")))]
use super::MAX_FRAME;
use super::router::InboundRouter;
use super::tls::{TlsConfig, tls_server_name};
use super::{
    BULK_CHUNK, BULK_QUEUE, Backoff, DATA_QUEUE, DialMode, FramePacing, FrameSlab, MSG_QUEUE, PeerFrame,
    PeerLink, Peers, Prefaced, QXTP_LEN, STALL, StreamRole, Unprefaced, decode_preface,
    encode_group_snapshot_req, encode_preface,
};
use crate::node::Ev;

const MAX_BATCH_FRAMES: usize = 64;
const MAX_BATCH_BYTES: usize = 256 << 10;

enum OutboundState {
    /// Idle until the first queued frame arrives (`DialMode::Lazy`).
    Idle,
    /// Ready to dial; carries an unsent frame if dequeued while idle or before handshake.
    Dialing { pending: Option<PeerFrame>, backoff: Backoff },
}

/// Outbound TCP writer stream enforcing `QXTP` preface + node hello before sending frames.
struct OutboundStream<W, S = Unprefaced> {
    writer: W,
    _state: PhantomData<S>,
}

impl<W: AsyncWrite + Unpin> OutboundStream<W, Unprefaced> {
    fn new(writer: W) -> Self {
        Self { writer, _state: PhantomData }
    }

    /// Writes the 8-byte `QXTP` preface (`role = 0`) followed by `[4B len=4][4B from]`.
    async fn send_hello(mut self, me: u32) -> Option<OutboundStream<W, Prefaced>> {
        let mut hello = [0u8; QXTP_LEN + 8];
        hello[..QXTP_LEN].copy_from_slice(&encode_preface(StreamRole::TcpPeer));
        hello[QXTP_LEN..QXTP_LEN + 4].copy_from_slice(&4u32.to_le_bytes());
        hello[QXTP_LEN + 4..].copy_from_slice(&me.to_le_bytes());
        let ok = within_stall(async {
            self.writer.write_all(&hello).await?;
            self.writer.flush().await
        })
        .await;
        ok.then_some(OutboundStream { writer: self.writer, _state: PhantomData })
    }
}

struct WireFrameMeta {
    hdr: [u8; 5],
    req: [u8; 24],
}

impl<W: AsyncWrite + Unpin> OutboundStream<W, Prefaced> {
    async fn send_unpaced_batch(&mut self, batch: &[PeerFrame]) -> bool {
        let metas: Vec<WireFrameMeta> = batch
            .iter()
            .map(|frame| {
                let req = match frame {
                    PeerFrame::GroupSnapshotRequest { cluster_id, slot } => {
                        encode_group_snapshot_req(*cluster_id, *slot)
                    }
                    _ => [0u8; 24],
                };
                WireFrameMeta { hdr: frame.wire_header(), req }
            })
            .collect();
        let mut slices = Vec::with_capacity(batch.len() * 3);
        for (meta, frame) in metas.iter().zip(batch) {
            slices.push(IoSlice::new(&meta.hdr));
            if matches!(frame, PeerFrame::GroupSnapshotRequest { .. }) {
                slices.push(IoSlice::new(&meta.req));
            } else {
                let (head, tail) = frame.as_slices();
                if !head.is_empty() {
                    slices.push(IoSlice::new(head));
                }
                if !tail.is_empty() {
                    slices.push(IoSlice::new(tail));
                }
            }
        }
        write_all_vectored_stalled(&mut self.writer, &mut slices).await
            && within_stall(self.writer.flush()).await
    }

    /// Sends a batch starting with `first`, coalescing any already-queued unpaced frames into one
    /// vectored write before flushing.
    async fn send_batch(
        &mut self,
        rx: &mut tmpsc::Receiver<PeerFrame>,
        first: PeerFrame,
        pacing: FramePacing,
    ) -> bool {
        if pacing == FramePacing::Paced {
            if !send_paced_frame(&mut self.writer, &first).await {
                return false;
            }
            while let Ok(frame) = rx.try_recv() {
                if !send_paced_frame(&mut self.writer, &frame).await {
                    return false;
                }
            }
            return within_stall(self.writer.flush()).await;
        }
        let mut batch = Vec::with_capacity(16);
        let mut total = first.payload_len();
        batch.push(first);
        while batch.len() < MAX_BATCH_FRAMES && total < MAX_BATCH_BYTES {
            let Ok(frame) = rx.try_recv() else { break };
            total += frame.payload_len();
            batch.push(frame);
        }
        self.send_unpaced_batch(&batch).await
    }
}

/// Inbound TCP reader stream enforcing `QXTP` preface + peer hello before yielding frames.
struct InboundStream<R, S = Unprefaced> {
    reader: R,
    slab: FrameSlab,
    _state: PhantomData<S>,
}

impl<R: AsyncRead + Unpin> InboundStream<R, Unprefaced> {
    fn new(reader: R) -> Self {
        Self { reader, slab: FrameSlab::new(), _state: PhantomData }
    }

    async fn read_hello(mut self) -> Option<(u32, InboundStream<R, Prefaced>)> {
        let mut preface = [0u8; QXTP_LEN];
        let Ok(Ok(_)) =
            tokio::time::timeout(Duration::from_secs(5), self.reader.read_exact(&mut preface)).await
        else {
            return None;
        };
        if decode_preface(&preface).ok() != Some(StreamRole::TcpPeer) {
            return None;
        }
        let Ok(Ok(hello)) =
            tokio::time::timeout(Duration::from_secs(5), self.slab.read_frame(&mut self.reader)).await
        else {
            return None;
        };
        let from = <[u8; 4]>::try_from(&hello[..]).map(u32::from_le_bytes).ok()?;
        Some((from, InboundStream { reader: self.reader, slab: self.slab, _state: PhantomData }))
    }
}

impl<R: AsyncRead + Unpin> InboundStream<R, Prefaced> {
    async fn read_frame(&mut self) -> io::Result<Bytes> {
        self.slab.read_frame(&mut self.reader).await
    }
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
    if let PeerFrame::GroupSnapshotRequest { cluster_id, slot } = frame {
        let req = encode_group_snapshot_req(*cluster_id, *slot);
        return send_paced_slice(w, &req).await;
    }
    let (head, tail) = frame.as_slices();
    send_paced_slice(w, head).await && send_paced_slice(w, tail).await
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
        DialMode::Eager => OutboundState::Dialing { pending: None, backoff: Backoff::new() },
    };
    loop {
        match state {
            OutboundState::Idle => {
                let Some(frame) = rx.recv().await else { return };
                state = OutboundState::Dialing { pending: Some(frame), backoff: Backoff::new() };
            }
            OutboundState::Dialing { mut pending, mut backoff } => {
                if let Ok(Ok(w)) = tokio::time::timeout(STALL, connect()).await
                    && let Some(mut stream) = OutboundStream::new(w).send_hello(me).await
                {
                    let mut ok = true;
                    if let Some(frame) = pending.take() {
                        ok = stream.send_batch(&mut rx, frame, pacing).await;
                        if ok {
                            backoff.reset();
                        }
                    }
                    if ok {
                        loop {
                            let Some(frame) = rx.recv().await else { return };
                            if !stream.send_batch(&mut rx, frame, pacing).await {
                                break;
                            }
                            backoff.reset();
                        }
                    }
                }
                if rx.is_closed() {
                    return;
                }
                backoff.sleep_and_step().await;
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

#[cfg(all(test, not(feature = "shuttle")))]
pub async fn inbound(s: impl AsyncRead + Unpin, events: Sender<Ev>) {
    inbound_routed(s, InboundRouter::Single(events)).await;
}

/// Reads inbound frames from `s` and dispatches them via `router`.
pub async fn inbound_routed(s: impl AsyncRead + Unpin, router: InboundRouter) {
    let Some((from, mut stream)) = InboundStream::new(s).read_hello().await else {
        return;
    };
    while let Ok(frame) = stream.read_frame().await {
        if let Some(frame) = PeerFrame::decode(frame)
            && !router.dispatch(from, frame).await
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
    spawn_tcp_inbound_routed(listener, InboundRouter::Single(events), tls);
}

/// Accepts incoming Tokio TCP (or mTLS-over-TCP) peer connections into `router`.
pub fn spawn_tcp_inbound_routed(listener: TcpListener, router: InboundRouter, tls: Option<&TlsConfig>) {
    let acceptor = tls.map(|t| TlsAcceptor::from(t.server.clone()));
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            let _ = s.set_nodelay(true);
            let router = router.clone();
            if let Some(acc) = acceptor.clone() {
                tokio::spawn(async move {
                    if let Ok(tls_stream) = tokio::time::timeout(STALL, acc.accept(s)).await
                        && let Ok(tls_stream) = tls_stream
                    {
                        inbound_routed(tls_stream, router).await;
                    }
                });
            } else {
                tokio::spawn(inbound_routed(s, router));
            }
        }
    });
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `events`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound(listener: turmoil::net::TcpListener, events: Sender<Ev>) {
    spawn_turmoil_inbound_routed(listener, InboundRouter::Single(events));
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `router`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound_routed(listener: turmoil::net::TcpListener, router: InboundRouter) {
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            tokio::spawn(inbound_routed(s, router.clone()));
        }
    });
}
