//! TCP (and optional `tokio-rustls` mTLS) peer lane adapter with vectored batch writes and
//! bounded `BytesMut` slab reading.

use std::io::{self, IoSlice};
use std::marker::PhantomData;
use std::time::Duration;

use bytes::Bytes;
#[cfg(all(test, not(feature = "shuttle")))]
use rustls::pki_types::CertificateDer;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc as tmpsc;
#[cfg(all(test, not(feature = "shuttle")))]
use tokio::sync::mpsc::Sender;

#[cfg(all(test, not(feature = "shuttle")))]
use super::MAX_FRAME;
use super::lane::{Lane, LaneStream, run_bulk_lane, run_frame_lane, within_stall, within_stall_val};
#[cfg(all(test, not(feature = "shuttle")))]
use super::router::InboundRouter;
use super::router::InboundSink;
use super::{
    BULK_QUEUE, BulkItem, DATA_QUEUE, DialMode, FramePacing, FrameSlab, HI_DATA_QUEUE, HI_QUEUE, MSG_QUEUE,
    PeerFrame, PeerLink, Prefaced, PriorityRx, QXTP_LEN, STALL, StreamRole, Unprefaced, decode_preface,
    encode_group_snapshot_chunk_hdr, encode_group_snapshot_req, encode_preface,
};
#[cfg(all(test, not(feature = "shuttle")))]
use super::{PEER_IDLE_READ_TIMEOUT, PEER_PRE_AUTH_TIMEOUT, tls::peer_certs_match_node_id};
#[cfg(all(test, not(feature = "shuttle")))]
use crate::node::Ev;

#[cfg(all(test, not(feature = "shuttle")))]
pub use super::tcp_net::{dial_tcp, spawn_turmoil_inbound, spawn_turmoil_inbound_routed};
pub use super::tcp_net::{spawn_tcp_inbound, spawn_tcp_inbound_routed, tcp_peers};

struct TcpLane<F> {
    me: u32,
    connect: F,
}

impl<S, C, F> Lane for TcpLane<F>
where
    S: AsyncWrite + Unpin,
    C: Future<Output = io::Result<S>>,
    F: Fn() -> C,
{
    type Stream = OutboundStream<S, Prefaced>;

    async fn connect(&mut self) -> Option<Self::Stream> {
        let w = tokio::time::timeout(STALL, (self.connect)()).await.ok()?.ok()?;
        OutboundStream::new(w).send_hello(self.me).await
    }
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
    req: [u8; 40],
    req_len: u8,
}

impl<W: AsyncWrite + Unpin> LaneStream for OutboundStream<W, Prefaced> {
    async fn send_unpaced_batch(&mut self, batch: &[PeerFrame]) -> bool {
        let metas: Vec<WireFrameMeta> = batch
            .iter()
            .map(|frame| {
                let mut req = [0u8; 40];
                let req_len = match frame {
                    PeerFrame::GroupSnapshotRequest { cluster_id, slot } => {
                        req[..24].copy_from_slice(&encode_group_snapshot_req(*cluster_id, *slot));
                        24
                    }
                    PeerFrame::GroupSnapshotChunk { cluster_id, through, offset, total_len, .. } => {
                        req.copy_from_slice(&encode_group_snapshot_chunk_hdr(
                            *cluster_id,
                            *through,
                            *offset,
                            *total_len,
                        ));
                        40
                    }
                    _ => 0,
                };
                WireFrameMeta { hdr: frame.wire_header(), req, req_len }
            })
            .collect();
        let mut slices = Vec::with_capacity(batch.len() * 3);
        for (meta, frame) in metas.iter().zip(batch) {
            slices.push(IoSlice::new(&meta.hdr));
            if meta.req_len > 0 {
                slices.push(IoSlice::new(&meta.req[..meta.req_len as usize]));
            }
            let (head, tail) = frame.as_slices();
            if !head.is_empty() {
                slices.push(IoSlice::new(head));
            }
            if !tail.is_empty() {
                slices.push(IoSlice::new(tail));
            }
        }
        write_all_vectored_stalled(&mut self.writer, &mut slices).await
            && within_stall(self.writer.flush()).await
    }

    async fn write_header(&mut self, hdr: &[u8]) -> bool {
        within_stall(self.writer.write_all(hdr)).await
    }

    async fn write_paced_chunk(&mut self, chunk: Bytes) -> bool {
        within_stall(async {
            self.writer.write_all(&chunk).await?;
            self.writer.flush().await
        })
        .await
    }

    async fn flush(&mut self) -> bool {
        within_stall(self.writer.flush()).await
    }
}

/// Inbound TCP reader stream enforcing `QXTP` preface + peer hello before yielding frames.
pub(super) struct InboundStream<R, S = Unprefaced> {
    reader: R,
    slab: FrameSlab,
    _state: PhantomData<S>,
}

impl<R: AsyncRead + Unpin> InboundStream<R, Unprefaced> {
    pub(super) fn new(reader: R) -> Self {
        Self { reader, slab: FrameSlab::new(), _state: PhantomData }
    }

    /// Reads the `QXTP` preface and hello without an inner timeout (caller applies outer deadline).
    pub(super) async fn read_hello_unbounded(mut self) -> Option<(u32, InboundStream<R, Prefaced>)> {
        let mut preface = [0u8; QXTP_LEN];
        self.reader.read_exact(&mut preface).await.ok()?;
        if decode_preface(&preface).ok() != Some(StreamRole::TcpPeer) {
            return None;
        }
        let mut hello = [0u8; 8];
        self.reader.read_exact(&mut hello).await.ok()?;
        if u32::from_le_bytes(hello[0..4].try_into().ok()?) != 4 {
            return None;
        }
        let from = u32::from_le_bytes(hello[4..8].try_into().ok()?);
        Some((from, InboundStream { reader: self.reader, slab: self.slab, _state: PhantomData }))
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    async fn read_hello(self) -> Option<(u32, InboundStream<R, Prefaced>)> {
        tokio::time::timeout(PEER_PRE_AUTH_TIMEOUT, self.read_hello_unbounded()).await.ok().flatten()
    }
}

impl<R: AsyncRead + Unpin> InboundStream<R, Prefaced> {
    pub(super) async fn read_frames_into(
        mut self,
        from: u32,
        sink: &impl InboundSink,
        idle_timeout: Duration,
    ) {
        while let Ok(Ok(frame)) =
            tokio::time::timeout(idle_timeout, self.slab.read_frame(&mut self.reader)).await
        {
            if let Some(frame) = PeerFrame::decode(frame)
                && !sink.deliver(from, frame).await
            {
                return;
            }
        }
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

/// Writes all `slices` using `write_vectored`, requiring forward progress within [`STALL`] on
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
#[cfg(all(test, not(feature = "shuttle")))]
pub async fn outbound_with<S, C>(
    me: u32,
    connect: impl Fn() -> C,
    rx: tmpsc::Receiver<PeerFrame>,
    pacing: FramePacing,
    dial: DialMode,
) where
    S: AsyncWrite + Unpin,
    C: Future<Output = io::Result<S>>,
{
    run_frame_lane(TcpLane { me, connect }, PriorityRx::new(None, rx), pacing, dial).await;
}

pub(super) async fn outbound_bulk_tracked<S, C>(
    me: u32,
    connect: impl Fn() -> C,
    rx: tmpsc::Receiver<BulkItem>,
) where
    S: AsyncWrite + Unpin,
    C: Future<Output = io::Result<S>>,
{
    run_bulk_lane(TcpLane { me, connect }, rx).await;
}

/// Starts four connections to a peer: `ctrl`, `msgs`, `data` unpaced (with high-priority queues),
/// and `bulk` paced with permit guards (K9, K11).
pub fn peer_link<S, C>(me: u32, connect: impl Fn() -> C + Clone + Send + 'static) -> PeerLink
where
    S: AsyncWrite + Unpin + Send + 'static,
    C: Future<Output = io::Result<S>> + Send + 'static,
{
    let (hi_ctrl, hi_ctrl_rx) = tmpsc::channel(HI_QUEUE);
    let (ctrl, ctrl_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(run_frame_lane(
        TcpLane { me, connect: connect.clone() },
        PriorityRx::new(Some(hi_ctrl_rx), ctrl_rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    let (hi_msgs, hi_msgs_rx) = tmpsc::channel(HI_QUEUE);
    let (msgs, msgs_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(run_frame_lane(
        TcpLane { me, connect: connect.clone() },
        PriorityRx::new(Some(hi_msgs_rx), msgs_rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    let (hi_data, hi_data_rx) = tmpsc::channel(HI_DATA_QUEUE);
    let (data, data_rx) = tmpsc::channel(DATA_QUEUE);
    tokio::spawn(run_frame_lane(
        TcpLane { me, connect: connect.clone() },
        PriorityRx::new(Some(hi_data_rx), data_rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    let (bulk, bulk_rx) = tmpsc::channel(BULK_QUEUE);
    tokio::spawn(outbound_bulk_tracked(me, connect, bulk_rx));
    PeerLink::new_prioritized(hi_ctrl, ctrl, hi_msgs, msgs, hi_data, data, bulk)
}

#[cfg(all(test, not(feature = "shuttle")))]
pub async fn inbound(s: impl AsyncRead + Unpin, events: Sender<Ev>) {
    inbound_sink(s, InboundRouter::Single(events)).await;
}

/// Reads inbound frames from `s` and delivers them into `sink`.
#[cfg(all(test, not(feature = "shuttle")))]
pub async fn inbound_sink(s: impl AsyncRead + Unpin, sink: impl InboundSink) {
    inbound_sink_checked(s, sink, None, PEER_IDLE_READ_TIMEOUT).await;
}

/// Reads inbound frames with explicit peer cert SAN URI check and idle timeout (K7, K15).
#[cfg(all(test, not(feature = "shuttle")))]
pub(crate) async fn inbound_routed_checked(
    s: impl AsyncRead + Unpin,
    router: InboundRouter,
    peer_certs: Option<&[CertificateDer<'_>]>,
    idle_timeout: Duration,
) {
    inbound_sink_checked(s, router, peer_certs, idle_timeout).await;
}

/// Reads inbound frames into `sink` with explicit peer cert SAN URI check and idle timeout.
#[cfg(all(test, not(feature = "shuttle")))]
pub(crate) async fn inbound_sink_checked(
    s: impl AsyncRead + Unpin,
    sink: impl InboundSink,
    peer_certs: Option<&[CertificateDer<'_>]>,
    idle_timeout: Duration,
) {
    let Some((from, stream)) = InboundStream::new(s).read_hello().await else {
        return;
    };
    if let Some(certs) = peer_certs
        && !peer_certs_match_node_id(Some(certs), from)
    {
        return;
    }
    stream.read_frames_into(from, &sink, idle_timeout).await;
}
