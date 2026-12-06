//! Peer framing, priority queues, connection lifecycle, and Tokio TCP / `turmoil` adapters.

use std::cell::Cell;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self as tmpsc, Sender};

use crate::node::Ev;

/// Largest frame on a peer link; snapshots larger than this are not taken.
pub const MAX_FRAME: usize = 64 << 20;

/// Most time one chunk of a peer frame may take to be accepted by the socket.
pub const STALL: Duration = Duration::from_secs(2);

/// A frame is written in chunks of this size, each within `STALL`: a large snapshot on a
/// slow but draining link is not cut off, a link that drains nothing is.
pub const CHUNK: usize = 64 << 10;

/// A bulk frame (a snapshot) is written in chunks of this size, each flushed within `STALL`
/// and followed by a pause as long as it took. On a link whose bottleneck is one FIFO
/// queue, the consensus connection's frames then wait behind at most one chunk and get at
/// least half the link. Over 3 MiB/s with 1 ms latency, 64 KiB chunks (21 ms each) still
/// outlast the commit latency and the followers suspect the leader; much smaller ones
/// lose time to the timer's 1 ms granularity on every pause.
const BULK_CHUNK: usize = 32 << 10;

const MIN_BACKOFF: Duration = Duration::from_millis(100);
pub const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// Frames queued for one peer's consensus connection.
const MSG_QUEUE: usize = 4096;
/// Snapshots queued for one peer's bulk connection besides the one being sent: each may be
/// up to `MAX_FRAME`, and a peer that asks again meanwhile can wait for the next.
const BULK_QUEUE: usize = 1;

/// A frame between replicas: `[kind u8][payload]`.
#[derive(Debug)]
pub enum PeerFrame {
    Msg(Bytes),
    SnapshotRequest,
    Snapshot(Bytes),
}

impl PeerFrame {
    pub fn encode(&self) -> Vec<u8> {
        let (kind, body): (u8, &[u8]) = match self {
            PeerFrame::Msg(b) => (0, b),
            PeerFrame::SnapshotRequest => (1, &[]),
            PeerFrame::Snapshot(b) => (2, b),
        };
        let mut v = Vec::with_capacity(1 + body.len());
        v.push(kind);
        v.extend_from_slice(body);
        v
    }

    pub fn decode(b: Bytes) -> Option<Self> {
        match b.first()? {
            0 => Some(PeerFrame::Msg(b.slice(1..))),
            1 => Some(PeerFrame::SnapshotRequest),
            2 => Some(PeerFrame::Snapshot(b.slice(1..))),
            _ => None,
        }
    }
}

/// The bounded queues to one peer, each drained onto its own connection. Liveness probes take
/// `ctrl`, consensus messages take `msgs`, bulk payload messages (`Data`, `Entries`) take
/// `data`, and snapshots take the paced `bulk` queue: liveness never waits behind proposal
/// payloads, and consensus never waits behind bulk data or a snapshot.
#[derive(Debug)]
pub struct PeerLink {
    ctrl: Sender<Vec<u8>>,
    msgs: Sender<Vec<u8>>,
    data: Sender<Vec<u8>>,
    bulk: Sender<Vec<u8>>,
    /// Bytes queued onto this link, 4-byte length prefixes included; dropped frames are not.
    sent: Cell<u64>,
}

impl PeerLink {
    pub fn new(
        ctrl: Sender<Vec<u8>>,
        msgs: Sender<Vec<u8>>,
        data: Sender<Vec<u8>>,
        bulk: Sender<Vec<u8>>,
    ) -> Self {
        Self { ctrl, msgs, data, bulk, sent: Cell::new(0) }
    }

    /// Queues `frame`, or drops it if its queue is full (the peer is unreachable or slow):
    /// the protocol retransmits what still matters, and a lagging peer asks for a snapshot
    /// again.
    pub fn send(&self, frame: PeerFrame) {
        self.send_on(frame, quepaxa::OutboundClass::Consensus);
    }

    /// Queues a protocol message on the connection matching its [`quepaxa::OutboundClass`].
    pub fn send_outbound(&self, o: quepaxa::Outbound) {
        let class = o.class();
        self.send_on(PeerFrame::Msg(o.frame.into_bytes()), class);
    }

    fn send_on(&self, frame: PeerFrame, class: quepaxa::OutboundClass) {
        let queue = if matches!(frame, PeerFrame::Snapshot(_)) {
            &self.bulk
        } else {
            match class {
                quepaxa::OutboundClass::Control => &self.ctrl,
                quepaxa::OutboundClass::Bulk => &self.data,
                _ => &self.msgs,
            }
        };
        let frame = frame.encode();
        let len = 4 + frame.len() as u64;
        if queue.try_send(frame).is_ok() {
            self.sent.set(self.sent.get() + len);
        }
    }
}

/// All known peer links for a replica, plus egress byte accounting.
#[derive(Debug, Default)]
pub struct Peers {
    links: HashMap<u32, PeerLink>,
}

impl Peers {
    pub fn insert(&mut self, id: u32, link: PeerLink) {
        self.links.insert(id, link);
    }

    pub fn contains(&self, id: u32) -> bool {
        self.links.contains_key(&id)
    }

    pub fn send(&self, to: u32, frame: PeerFrame) {
        if let Some(p) = self.links.get(&to) {
            p.send(frame);
        }
    }

    pub fn send_outbound(&self, o: quepaxa::Outbound) {
        if let Some(p) = self.links.get(&o.to.0) {
            p.send_outbound(o);
        }
    }

    pub fn egress_summary(&self) -> String {
        let mut egress: Vec<_> = self.links.iter().map(|(id, p)| (*id, p.sent.get())).collect();
        egress.sort_unstable();
        let parts: Vec<String> = egress.iter().map(|(id, b)| format!("{id}={b}")).collect();
        parts.join(",")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FramePacing {
    Unpaced,
    Paced,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DialMode {
    #[cfg(all(test, not(feature = "shuttle")))]
    Eager,
    Lazy,
}

enum OutboundState {
    /// Idle until the first queued frame arrives (`DialMode::Lazy`).
    Idle,
    /// Ready to dial; carries an unsent frame if dequeued while idle or before handshake.
    Dialing { pending: Option<Vec<u8>>, backoff: Duration },
}

/// Reads one length-prefixed frame; the buffer grows with the bytes actually received, so
/// an advertised length alone cannot reserve memory.
pub async fn read_frame(s: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Bytes> {
    let len = s.read_u32_le().await? as usize;
    if len > MAX_FRAME {
        return Err(std::io::Error::other("frame too large"));
    }
    // Grows with the bytes that arrive, not with the advertised length.
    let mut buf = Vec::new();
    s.take(len as u64).read_to_end(&mut buf).await?;
    if buf.len() != len {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(Bytes::from(buf))
}

/// Whether `io` finished, successfully, within `STALL`.
async fn within_stall(io: impl Future<Output = std::io::Result<()>>) -> bool {
    matches!(tokio::time::timeout(STALL, io).await, Ok(Ok(())))
}

/// Writes one length-prefixed frame, giving up if the socket stops taking bytes for `STALL`.
/// A `Paced` frame yields between chunks (see `BULK_CHUNK`).
async fn send_frame(w: &mut (impl AsyncWrite + Unpin), frame: &[u8], pacing: FramePacing) -> bool {
    if !within_stall(w.write_u32_le(frame.len() as u32)).await {
        return false;
    }
    if pacing == FramePacing::Unpaced {
        for chunk in frame.chunks(CHUNK) {
            if !within_stall(w.write_all(chunk)).await {
                return false;
            }
        }
        return true;
    }
    for chunk in frame.chunks(BULK_CHUNK) {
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

/// Sends a batch starting with `first`, coalescing any already-queued frames before flushing.
async fn send_batch<S: AsyncWrite + Unpin>(
    w: &mut BufWriter<S>,
    rx: &mut tmpsc::Receiver<Vec<u8>>,
    first: &[u8],
    pacing: FramePacing,
) -> bool {
    if !send_frame(w, first, pacing).await {
        return false;
    }
    while let Ok(frame) = rx.try_recv() {
        if !send_frame(w, &frame, pacing).await {
            return false;
        }
    }
    within_stall(w.flush()).await
}

/// Keeps a connection to `peer`, reconnecting forever with exponential backoff (reset once
/// a connection carries a frame); lost frames are retransmitted by the protocol.
#[cfg(all(test, not(feature = "shuttle")))]
pub async fn outbound<S, C>(
    me: u32,
    connect: impl Fn() -> C,
    rx: tmpsc::Receiver<Vec<u8>>,
    pacing: FramePacing,
) where
    S: AsyncWrite + Unpin,
    C: Future<Output = std::io::Result<S>>,
{
    outbound_with(me, connect, rx, pacing, DialMode::Eager).await;
}

/// Keeps a connection to `peer`, optionally waiting until the first queued frame before
/// dialing (`DialMode::Lazy`) so idle bulk/data channels open no sockets and TCP starts with
/// the link's live RTT rather than an empty startup handshake.
pub async fn outbound_with<S, C>(
    me: u32,
    connect: impl Fn() -> C,
    mut rx: tmpsc::Receiver<Vec<u8>>,
    pacing: FramePacing,
    dial: DialMode,
) where
    S: AsyncWrite + Unpin,
    C: Future<Output = std::io::Result<S>>,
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
                if let Ok(Ok(s)) = tokio::time::timeout(STALL, connect()).await {
                    let mut w = BufWriter::with_capacity(CHUNK, s);
                    let mut ok = send_frame(&mut w, &me.to_le_bytes(), FramePacing::Unpaced).await;
                    if ok && let Some(frame) = pending.take() {
                        ok = send_batch(&mut w, &mut rx, &frame, pacing).await;
                        if ok {
                            backoff = MIN_BACKOFF;
                        }
                    } else {
                        ok = ok && within_stall(w.flush()).await;
                    }
                    if ok {
                        loop {
                            let Some(frame) = rx.recv().await else { return };
                            if !send_batch(&mut w, &mut rx, &frame, pacing).await {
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

/// Starts four connections to a peer: liveness/probes on `ctrl`, consensus messages on `msgs`,
/// bulk data (`Data`, `Entries`) unpaced on `data`, and snapshots paced on `bulk`, so liveness
/// never waits behind proposal payloads and consensus never waits behind bulk data or
/// snapshots. Connections dial lazily on their first queued frame; the peer tells them apart
/// by frame kind.
pub fn peer_link<S, C>(me: u32, connect: impl Fn() -> C + Clone + Send + 'static) -> PeerLink
where
    S: AsyncWrite + Unpin + Send + 'static,
    C: Future<Output = std::io::Result<S>> + Send + 'static,
{
    let (ctrl, rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(outbound_with(me, connect.clone(), rx, FramePacing::Unpaced, DialMode::Lazy));
    let (msgs, rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(outbound_with(me, connect.clone(), rx, FramePacing::Unpaced, DialMode::Lazy));
    let (data, rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(outbound_with(me, connect.clone(), rx, FramePacing::Unpaced, DialMode::Lazy));
    let (bulk, rx) = tmpsc::channel(BULK_QUEUE);
    tokio::spawn(outbound_with(me, connect, rx, FramePacing::Paced, DialMode::Lazy));
    PeerLink::new(ctrl, msgs, data, bulk)
}

pub async fn inbound(s: impl AsyncRead + Unpin, events: tmpsc::Sender<Ev>) {
    let mut s = BufReader::with_capacity(64 << 10, s);
    let Ok(Ok(hello)) = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut s)).await else {
        return;
    };
    let Ok(from) = <[u8; 4]>::try_from(&hello[..]).map(u32::from_le_bytes) else { return };
    while let Ok(frame) = read_frame(&mut s).await {
        if let Some(frame) = PeerFrame::decode(frame)
            && events.send(Ev::Peer { from, frame }).await.is_err()
        {
            return;
        }
    }
}

/// Connects to a peer over Tokio TCP with `TCP_NODELAY`.
pub async fn dial_tcp(addr: SocketAddr) -> std::io::Result<TcpStream> {
    let s = TcpStream::connect(addr).await?;
    let _ = s.set_nodelay(true);
    Ok(s)
}

/// Builds Tokio TCP links for all peers in `addrs` and returns the local listen address if
/// `me` appears in `addrs`.
pub fn tcp_peers(me: u32, addrs: impl IntoIterator<Item = (u32, SocketAddr)>) -> (Peers, Option<SocketAddr>) {
    let mut peers = Peers::default();
    let mut listen = None;
    for (id, addr) in addrs {
        if id == me {
            listen = Some(addr);
            continue;
        }
        peers.insert(id, peer_link(me, move || dial_tcp(addr)));
    }
    (peers, listen)
}

/// Accepts incoming Tokio TCP peer connections and feeds decoded frames into `events`.
pub fn spawn_tcp_inbound(listener: TcpListener, events: tmpsc::Sender<Ev>) {
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            let _ = s.set_nodelay(true);
            tokio::spawn(inbound(s, events.clone()));
        }
    });
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `events`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound(listener: turmoil::net::TcpListener, events: tmpsc::Sender<Ev>) {
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            tokio::spawn(inbound(s, events.clone()));
        }
    });
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
