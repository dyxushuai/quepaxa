//! Peer framing, priority queues, zero-RTT `QXTP` preface, bounded slab reader, and
//! TCP / mTLS / QUIC transport adapters.

mod lane;
mod link;
pub mod quic;
pub mod router;
pub mod tcp;
mod tcp_net;
pub mod tls;

use std::io;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use quepaxa::Frame;
use tokio::io::{AsyncRead, AsyncReadExt};

pub(crate) use link::{BulkItem, BulkPayload, PriorityRx};
pub use link::{PeerLink, Peers};

#[cfg(all(test, not(feature = "shuttle")))]
pub use tcp::{dial_tcp, outbound, outbound_with, peer_link, read_frame, spawn_turmoil_inbound_sink};
pub use tcp::{spawn_tcp_inbound_sink, tcp_peers};

/// Largest frame on a peer link; snapshots larger than this are chunked via `GroupSnapshotChunk`.
pub const MAX_FRAME: usize = 64 << 20;

/// Maximum payload bytes per `GroupSnapshotChunk` frame (K6, decoupled from `MAX_FRAME`).
pub const SNAPSHOT_CHUNK_BYTES: usize = 4 << 20;

/// Maximum concurrent inbound peer connections accepted per listener (K15).
pub const MAX_INBOUND_PEER_CONNS: usize = 256;

/// Maximum concurrent pre-auth inbound TCP connections awaiting handshake/hello (M4).
pub const MAX_PRE_AUTH_PEER_CONNS: usize = 64;

/// Maximum concurrent pre-auth inbound TCP connections per source IP (M4).
pub const MAX_PRE_AUTH_PER_IP: usize = 32;

/// Maximum time an inbound peer stream may spend completing pre-auth TLS + QXTP hello (M4).
pub const PEER_PRE_AUTH_TIMEOUT: Duration = Duration::from_secs(2);

/// Dedicated inbound slots reserved per configured peer ID so floods cannot block reconnects (M4).
pub const RESERVED_SLOTS_PER_PEER: usize = 8;

/// Idle read timeout before closing an inactive inbound peer stream (K15).
pub const PEER_IDLE_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// High-priority queue capacity reserved for `GroupPriority::High` groups (K9).
pub(crate) const HI_QUEUE: usize = 1024;
pub(crate) const HI_DATA_QUEUE: usize = 32;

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
pub(crate) const BULK_QUEUE: usize = 4;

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
    GroupSnapshotChunk { cluster_id: [u8; 16], through: u64, offset: u64, total_len: u64, data: Bytes },
}

pub(crate) fn encode_group_snapshot_req(cluster_id: [u8; 16], slot: u64) -> [u8; 24] {
    let mut buf = [0u8; 24];
    buf[..16].copy_from_slice(&cluster_id);
    buf[16..24].copy_from_slice(&slot.to_le_bytes());
    buf
}

pub(crate) fn encode_group_snapshot_chunk_hdr(
    cluster_id: [u8; 16],
    through: u64,
    offset: u64,
    total_len: u64,
) -> [u8; 40] {
    let mut buf = [0u8; 40];
    buf[..16].copy_from_slice(&cluster_id);
    buf[16..24].copy_from_slice(&through.to_le_bytes());
    buf[24..32].copy_from_slice(&offset.to_le_bytes());
    buf[32..40].copy_from_slice(&total_len.to_le_bytes());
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
            PeerFrame::GroupSnapshotChunk { .. } => 5,
        }
    }

    pub(crate) fn payload_len(&self) -> usize {
        1 + match self {
            PeerFrame::Msg(f) => f.len(),
            PeerFrame::SnapshotRequest => 0,
            PeerFrame::Snapshot(b) => b.len(),
            PeerFrame::GroupSnapshotRequest { .. } => 24,
            PeerFrame::GroupSnapshot { data, .. } => 16 + data.len(),
            PeerFrame::GroupSnapshotChunk { data, .. } => 40 + data.len(),
        }
    }

    pub(crate) fn as_slices(&self) -> (&[u8], &[u8]) {
        match self {
            PeerFrame::Msg(f) => f.as_slices(),
            PeerFrame::SnapshotRequest | PeerFrame::GroupSnapshotRequest { .. } => (&[], &[]),
            PeerFrame::Snapshot(b) => (b, &[]),
            PeerFrame::GroupSnapshot { cluster_id, data } => (cluster_id, data),
            PeerFrame::GroupSnapshotChunk { data, .. } => (&[], data),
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
            PeerFrame::GroupSnapshotChunk { cluster_id, through, offset, total_len, data } => (
                Bytes::copy_from_slice(&encode_group_snapshot_chunk_hdr(
                    *cluster_id,
                    *through,
                    *offset,
                    *total_len,
                )),
                data.clone(),
            ),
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
            5 => {
                if b.len() < 41 {
                    return None;
                }
                let mut cluster_id = [0u8; 16];
                cluster_id.copy_from_slice(&b[1..17]);
                let through = u64::from_le_bytes(b[17..25].try_into().ok()?);
                let offset = u64::from_le_bytes(b[25..33].try_into().ok()?);
                let total_len = u64::from_le_bytes(b[33..41].try_into().ok()?);
                Some(PeerFrame::GroupSnapshotChunk {
                    cluster_id,
                    through,
                    offset,
                    total_len,
                    data: b.slice(41..),
                })
            }
            _ => None,
        }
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

    pub(super) async fn read_frames_into(
        &mut self,
        reader: &mut (impl AsyncRead + Unpin),
        from: u32,
        sink: &impl router::InboundSink,
        idle_timeout: Duration,
    ) {
        while let Ok(Ok(frame)) = tokio::time::timeout(idle_timeout, self.read_frame(reader)).await {
            if let Some(frame) = PeerFrame::decode(frame)
                && !sink.deliver(from, frame).await
            {
                return;
            }
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod audit_tests;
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

/// Maximum total bytes accepted when reassembling chunked peer snapshots (512 MiB).
pub const MAX_SNAPSHOT_REASSEMBLY_BYTES: usize = 512 << 20;

/// Stateful sequential chunk reassembler for `GroupSnapshotChunk` frames.
#[derive(Debug, Default)]
pub struct SnapshotReassembler {
    through: u64,
    total_len: usize,
    buf: Vec<u8>,
}

impl SnapshotReassembler {
    /// Feeds one chunk and returns the complete snapshot bytes once `total_len` bytes arrive.
    pub fn accept_chunk(
        slot: &mut Option<Self>,
        through: u64,
        offset: u64,
        total_len: u64,
        data: &[u8],
    ) -> Option<Bytes> {
        let total = usize::try_from(total_len).ok()?;
        if total == 0 || total > MAX_SNAPSHOT_REASSEMBLY_BYTES || offset > total_len {
            *slot = None;
            return None;
        }
        if offset == 0 {
            *slot = Some(Self { through, total_len: total, buf: Vec::with_capacity(total.min(4 << 20)) });
        }
        let inc = slot.as_mut()?;
        if inc.through != through
            || inc.total_len != total
            || inc.buf.len() as u64 != offset
            || inc.buf.len().saturating_add(data.len()) > total
        {
            *slot = None;
            return None;
        }
        inc.buf.extend_from_slice(data);
        if inc.buf.len() == inc.total_len {
            let full = slot.take()?;
            return Some(Bytes::from(full.buf));
        }
        None
    }
}

/// Typestate marker for an outbound or inbound peer stream before exchanging its `QXTP` preface.
pub(super) struct Unprefaced;

/// Typestate marker for a peer stream after its `QXTP` preface and node identity succeeded.
pub(super) struct Prefaced;
