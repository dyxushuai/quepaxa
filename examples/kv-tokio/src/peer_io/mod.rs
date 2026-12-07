//! Peer framing, priority queues, zero-RTT `QXTP` preface, bounded slab reader, and
//! TCP / mTLS / QUIC transport adapters.

pub mod quic;
pub mod router;
pub mod tcp;
pub mod tls;

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use quepaxa::Frame;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::mpsc::Sender;

#[cfg(all(test, not(feature = "shuttle")))]
pub use tcp::{dial_tcp, outbound, outbound_with, peer_link, read_frame, spawn_turmoil_inbound};
pub use tcp::{spawn_tcp_inbound, tcp_peers};

/// Largest frame on a peer link; snapshots larger than this are not taken.
pub const MAX_FRAME: usize = 64 << 20;

/// Most time one chunk of a peer frame may take to be accepted by the socket.
pub const STALL: Duration = Duration::from_secs(2);

/// Initial and post-oversize-shrink capacity for per-stream `BytesMut` read slabs.
pub const INITIAL_SLAB: usize = 64 << 10;

/// Read slabs exceeding this capacity shrink back to `INITIAL_SLAB` once drained.
const SHRINK_THRESHOLD: usize = 256 << 10;

/// A frame is written in chunks of this size, each within `STALL`.
#[cfg(all(test, not(feature = "shuttle")))]
pub const CHUNK: usize = 64 << 10;

/// A bulk frame (a snapshot) is written in chunks of this size, each flushed within `STALL`
/// and followed by a pause as long as it took.
pub(crate) const BULK_CHUNK: usize = 32 << 10;

pub(crate) const MIN_BACKOFF: Duration = Duration::from_millis(100);
pub const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// Frames queued for one peer's consensus/control connection.
pub(crate) const MSG_QUEUE: usize = 4096;
/// Bulk payload frames (`Data`, `Entries`) queued for one peer.
pub(crate) const DATA_QUEUE: usize = 64;
/// Snapshots queued for one peer's paced bulk connection besides the one being sent.
pub(crate) const BULK_QUEUE: usize = 1;

/// TLS / QUIC ALPN identifier for the `kv-tokio` reference transport.
pub const ALPN: &[u8] = b"quepaxa-transport/1";

/// 8-byte unidirectional stream/connection preface magic (`"QXTP"`).
pub const QXTP_MAGIC: [u8; 4] = *b"QXTP";

/// Current `QXTP` preface protocol version.
pub const QXTP_VERSION: u8 = 1;

/// Length in bytes of the unidirectional `QXTP` preface.
pub const QXTP_LEN: usize = 8;

/// Peer transport backend selected by `--transport`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransportKind {
    #[default]
    Tcp,
    Quic,
}

/// Role byte carried in the 8-byte `QXTP` preface.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamRole {
    TcpPeer = 0,
    QuicControl = 1,
    QuicConsensus = 2,
    QuicBulk = 3,
    QuicSnapshot = 4,
}

impl StreamRole {
    pub fn from_byte(b: u8) -> Option<Self> {
        match b {
            0 => Some(Self::TcpPeer),
            1 => Some(Self::QuicControl),
            2 => Some(Self::QuicConsensus),
            3 => Some(Self::QuicBulk),
            4 => Some(Self::QuicSnapshot),
            _ => None,
        }
    }

    pub fn is_quic(self) -> bool {
        matches!(self, Self::QuicControl | Self::QuicConsensus | Self::QuicBulk | Self::QuicSnapshot)
    }
}

/// Encodes the 8-byte unidirectional `QXTP` preface:
/// `b"QXTP" | proto_ver: u8 (= 1) | role: u8 | flags: u16 LE (= 0)`.
#[must_use]
pub fn encode_preface(role: StreamRole) -> [u8; QXTP_LEN] {
    [QXTP_MAGIC[0], QXTP_MAGIC[1], QXTP_MAGIC[2], QXTP_MAGIC[3], QXTP_VERSION, role as u8, 0, 0]
}

/// Validates an 8-byte `QXTP` preface and returns its [`StreamRole`].
pub fn decode_preface(buf: &[u8; QXTP_LEN]) -> io::Result<StreamRole> {
    if buf[0..4] != QXTP_MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad QXTP magic"));
    }
    if buf[4] != QXTP_VERSION {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unsupported QXTP version"));
    }
    StreamRole::from_byte(buf[5])
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "unknown QXTP stream role"))
}

/// A frame between replicas: `[kind u8][payload]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerFrame {
    Msg(Frame),
    SnapshotRequest,
    Snapshot(Bytes),
    GroupSnapshotRequest { cluster_id: [u8; 16], slot: u64 },
    GroupSnapshot { cluster_id: [u8; 16], data: Bytes },
}

pub(crate) fn encode_group_snapshot_req(cluster_id: [u8; 16], slot: u64) -> [u8; 24] {
    let mut buf = [0u8; 24];
    buf[..16].copy_from_slice(&cluster_id);
    buf[16..24].copy_from_slice(&slot.to_le_bytes());
    buf
}

impl PeerFrame {
    pub(crate) fn kind(&self) -> u8 {
        match self {
            PeerFrame::Msg(_) => 0,
            PeerFrame::SnapshotRequest => 1,
            PeerFrame::Snapshot(_) => 2,
            PeerFrame::GroupSnapshotRequest { .. } => 3,
            PeerFrame::GroupSnapshot { .. } => 4,
        }
    }

    pub(crate) fn payload_len(&self) -> usize {
        1 + match self {
            PeerFrame::Msg(f) => f.len(),
            PeerFrame::SnapshotRequest => 0,
            PeerFrame::Snapshot(b) => b.len(),
            PeerFrame::GroupSnapshotRequest { .. } => 24,
            PeerFrame::GroupSnapshot { data, .. } => 16 + data.len(),
        }
    }

    pub(crate) fn as_slices(&self) -> (&[u8], &[u8]) {
        match self {
            PeerFrame::Msg(f) => f.as_slices(),
            PeerFrame::SnapshotRequest | PeerFrame::GroupSnapshotRequest { .. } => (&[], &[]),
            PeerFrame::Snapshot(b) => (b, &[]),
            PeerFrame::GroupSnapshot { cluster_id, data } => (cluster_id, data),
        }
    }

    pub(crate) fn as_bytes_parts(&self) -> (Bytes, Bytes) {
        match self {
            PeerFrame::Msg(f) => (f.head_bytes().clone(), f.tail_bytes().clone()),
            PeerFrame::SnapshotRequest => (Bytes::new(), Bytes::new()),
            PeerFrame::Snapshot(b) => (b.clone(), Bytes::new()),
            PeerFrame::GroupSnapshotRequest { cluster_id, slot } => {
                (Bytes::copy_from_slice(&encode_group_snapshot_req(*cluster_id, *slot)), Bytes::new())
            }
            PeerFrame::GroupSnapshot { cluster_id, data } => {
                (Bytes::copy_from_slice(cluster_id), data.clone())
            }
        }
    }

    pub(crate) fn wire_header(&self) -> [u8; 5] {
        let len = (self.payload_len() as u32).to_le_bytes();
        [len[0], len[1], len[2], len[3], self.kind()]
    }

    pub fn decode(b: Bytes) -> Option<Self> {
        match b.first()? {
            0 => Some(PeerFrame::Msg(Frame::from_bytes(b.slice(1..)))),
            1 => Some(PeerFrame::SnapshotRequest),
            2 => Some(PeerFrame::Snapshot(b.slice(1..))),
            3 => {
                if b.len() != 25 {
                    return None;
                }
                let mut cluster_id = [0u8; 16];
                cluster_id.copy_from_slice(&b[1..17]);
                let mut slot_bytes = [0u8; 8];
                slot_bytes.copy_from_slice(&b[17..25]);
                Some(PeerFrame::GroupSnapshotRequest { cluster_id, slot: u64::from_le_bytes(slot_bytes) })
            }
            4 => {
                if b.len() < 17 {
                    return None;
                }
                let mut cluster_id = [0u8; 16];
                cluster_id.copy_from_slice(&b[1..17]);
                Some(PeerFrame::GroupSnapshot { cluster_id, data: b.slice(17..) })
            }
            _ => None,
        }
    }
}

/// The bounded queues to one peer, each drained onto its own connection or QUIC stream.
#[derive(Debug)]
pub struct PeerLink {
    ctrl: Sender<PeerFrame>,
    msgs: Sender<PeerFrame>,
    data: Sender<PeerFrame>,
    bulk: Sender<PeerFrame>,
    /// Bytes queued onto this link, 4-byte length prefixes included; dropped frames are not.
    sent: AtomicU64,
}

impl PeerLink {
    pub fn new(
        ctrl: Sender<PeerFrame>,
        msgs: Sender<PeerFrame>,
        data: Sender<PeerFrame>,
        bulk: Sender<PeerFrame>,
    ) -> Self {
        Self { ctrl, msgs, data, bulk, sent: AtomicU64::new(0) }
    }

    /// Queues `frame`, or drops it if its queue is full.
    pub fn send(&self, frame: PeerFrame) {
        self.send_on(frame, quepaxa::OutboundClass::Consensus);
    }

    /// Queues a protocol message on the connection/stream matching its [`quepaxa::OutboundClass`].
    pub fn send_outbound(&self, o: quepaxa::Outbound) {
        let class = o.class();
        self.send_on(PeerFrame::Msg(o.frame), class);
    }

    /// Queues `frame` on the queue matching `class` (`Snapshot` / `GroupSnapshot` always use `bulk`).
    pub fn send_on(&self, frame: PeerFrame, class: quepaxa::OutboundClass) {
        let queue = if matches!(frame, PeerFrame::Snapshot(_) | PeerFrame::GroupSnapshot { .. }) {
            &self.bulk
        } else {
            match class {
                quepaxa::OutboundClass::Control => &self.ctrl,
                quepaxa::OutboundClass::Bulk => &self.data,
                _ => &self.msgs,
            }
        };
        let len = 4 + frame.payload_len() as u64;
        if queue.try_send(frame).is_ok() {
            self.sent.fetch_add(len, Ordering::Relaxed);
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

    pub fn get(&self, id: u32) -> Option<&PeerLink> {
        self.links.get(&id)
    }

    pub fn sent_bytes(&self, to: u32) -> u64 {
        self.links.get(&to).map_or(0, |p| p.sent.load(Ordering::Relaxed))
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
        let mut egress: Vec<_> =
            self.links.iter().map(|(id, p)| (*id, p.sent.load(Ordering::Relaxed))).collect();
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

/// Reusable `BytesMut` slab reader: starts at `INITIAL_SLAB` (64 KiB), never reserves from an
/// untrusted length prefix, splits frames zero-copy via `split_to(len).freeze()`, and shrinks
/// back to `INITIAL_SLAB` after oversized frames (`> 256 KiB`).
#[derive(Debug)]
pub struct FrameSlab {
    buf: BytesMut,
}

impl Default for FrameSlab {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameSlab {
    pub fn new() -> Self {
        Self { buf: BytesMut::with_capacity(INITIAL_SLAB) }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    pub async fn read_frame(&mut self, s: &mut (impl AsyncRead + Unpin)) -> io::Result<Bytes> {
        while self.buf.len() < 4 {
            if self.buf.capacity() == self.buf.len() {
                self.buf.reserve(INITIAL_SLAB);
            }
            if s.read_buf(&mut self.buf).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        let len = u32::from_le_bytes(self.buf[..4].try_into().expect("4 bytes")) as usize;
        if len > MAX_FRAME {
            return Err(io::Error::other("frame too large"));
        }
        self.buf.advance(4);
        while self.buf.len() < len {
            let need = len - self.buf.len();
            if self.buf.capacity() - self.buf.len() < 4096.min(need) {
                self.buf.reserve(need.min(INITIAL_SLAB));
            }
            if s.read_buf(&mut self.buf).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        let frame = self.buf.split_to(len).freeze();
        if self.buf.capacity() > SHRINK_THRESHOLD {
            if self.buf.is_empty() {
                self.buf = BytesMut::with_capacity(INITIAL_SLAB);
            } else if self.buf.len() <= INITIAL_SLAB {
                let mut reset = BytesMut::with_capacity(INITIAL_SLAB);
                reset.extend_from_slice(&self.buf);
                self.buf = reset;
            }
        }
        Ok(frame)
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;

/// Exponential reconnect backoff capped at `MAX_BACKOFF`.
pub(super) struct Backoff(Duration);

impl Backoff {
    pub(super) fn new() -> Self {
        Self(MIN_BACKOFF)
    }

    pub(super) fn reset(&mut self) {
        self.0 = MIN_BACKOFF;
    }

    pub(super) async fn sleep_and_step(&mut self) {
        tokio::time::sleep(self.0).await;
        self.0 = (self.0 * 2).min(MAX_BACKOFF);
    }
}

/// Typestate marker for an outbound or inbound peer stream before exchanging its `QXTP` preface.
pub(super) struct Unprefaced;

/// Typestate marker for a peer stream after its `QXTP` preface and node identity succeeded.
pub(super) struct Prefaced;
