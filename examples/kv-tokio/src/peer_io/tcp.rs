//! TCP (and optional `tokio-rustls` mTLS) peer links with vectored batch writes and
//! bounded `BytesMut` slab reading.

use std::io::{self, IoSlice};
use std::marker::PhantomData;
use std::time::Duration;

use bytes::Bytes;
use rustls::pki_types::CertificateDer;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc as tmpsc;
#[cfg(all(test, not(feature = "shuttle")))]
use tokio::sync::mpsc::Sender;

#[cfg(all(test, not(feature = "shuttle")))]
use super::MAX_FRAME;
use super::router::InboundRouter;
use super::tls::peer_certs_match_node_id;
use super::{
    BULK_CHUNK, BULK_QUEUE, Backoff, BulkItem, BulkPayload, DATA_QUEUE, DialMode, FramePacing, FrameSlab,
    HI_DATA_QUEUE, HI_QUEUE, MSG_QUEUE, PEER_IDLE_READ_TIMEOUT, PeerFrame, PeerLink, Prefaced, PriorityRx,
    QXTP_LEN, STALL, StreamRole, Unprefaced, decode_preface, encode_group_snapshot_chunk_hdr,
    encode_group_snapshot_req, encode_preface,
};
#[cfg(all(test, not(feature = "shuttle")))]
use crate::node::Ev;

#[cfg(all(test, not(feature = "shuttle")))]
pub use super::tcp_net::{dial_tcp, spawn_turmoil_inbound, spawn_turmoil_inbound_routed};
pub use super::tcp_net::{spawn_tcp_inbound, spawn_tcp_inbound_routed, tcp_peers};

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
    req: [u8; 40],
    req_len: u8,
}

impl<W: AsyncWrite + Unpin> OutboundStream<W, Prefaced> {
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

    /// Sends a batch starting with `first`, coalescing any already-queued unpaced frames into one
    /// vectored write before flushing.
    async fn send_batch(&mut self, rx: &mut PriorityRx, first: PeerFrame, pacing: FramePacing) -> bool {
        if pacing == FramePacing::Paced {
            if !send_paced_frame(&mut self.writer, &first).await {
                return false;
            }
            while let Some(frame) = rx.try_recv() {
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
            let Some(frame) = rx.try_recv() else { break };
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
        let mut hello = [0u8; 8];
        let Ok(Ok(_)) =
            tokio::time::timeout(Duration::from_secs(5), self.reader.read_exact(&mut hello)).await
        else {
            return None;
        };
        if u32::from_le_bytes(hello[0..4].try_into().ok()?) != 4 {
            return None;
        }
        let from = u32::from_le_bytes(hello[4..8].try_into().ok()?);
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
    if let PeerFrame::GroupSnapshotChunk { cluster_id, through, offset, total_len, data } = frame {
        let chdr = encode_group_snapshot_chunk_hdr(*cluster_id, *through, *offset, *total_len);
        return send_paced_slice(w, &chdr).await && send_paced_slice(w, data).await;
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
    outbound_prioritized(me, connect, PriorityRx::new(None, rx), pacing, dial).await;
}

async fn outbound_prioritized<S, C>(
    me: u32,
    connect: impl Fn() -> C,
    mut rx: PriorityRx,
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

async fn send_bulk_payload(w: &mut (impl AsyncWrite + Unpin), payload: &BulkPayload) -> bool {
    match payload {
        BulkPayload::Frame(frame) => send_paced_frame(w, frame).await && within_stall(w.flush()).await,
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
                if !send_paced_frame(w, &frame).await {
                    return false;
                }
                offset = end;
            }
            within_stall(w.flush()).await
        }
    }
}

pub(super) async fn outbound_bulk_tracked<S, C>(
    me: u32,
    connect: impl Fn() -> C,
    mut rx: tmpsc::Receiver<BulkItem>,
) where
    S: AsyncWrite + Unpin,
    C: Future<Output = io::Result<S>>,
{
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
        if let Ok(Ok(w)) = tokio::time::timeout(STALL, connect()).await
            && let Some(mut stream) = OutboundStream::new(w).send_hello(me).await
        {
            if send_bulk_payload(&mut stream.writer, &first.payload).await {
                drop(first.guard);
                backoff.reset();
                while let Some(item) = rx.recv().await {
                    if !send_bulk_payload(&mut stream.writer, &item.payload).await {
                        break;
                    }
                    drop(item.guard);
                    backoff.reset();
                }
            }
        } else if first.guard.is_none() {
            pending = Some(first);
        } else {
            // Release snapshot budget permit immediately instead of starving healthy peers on retry.
            drop(first);
        }
        if rx.is_closed() {
            return;
        }
        backoff.sleep_and_step().await;
    }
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
    tokio::spawn(outbound_prioritized(
        me,
        connect.clone(),
        PriorityRx::new(Some(hi_ctrl_rx), ctrl_rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    let (hi_msgs, hi_msgs_rx) = tmpsc::channel(HI_QUEUE);
    let (msgs, msgs_rx) = tmpsc::channel(MSG_QUEUE);
    tokio::spawn(outbound_prioritized(
        me,
        connect.clone(),
        PriorityRx::new(Some(hi_msgs_rx), msgs_rx),
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    let (hi_data, hi_data_rx) = tmpsc::channel(HI_DATA_QUEUE);
    let (data, data_rx) = tmpsc::channel(DATA_QUEUE);
    tokio::spawn(outbound_prioritized(
        me,
        connect.clone(),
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
    inbound_routed(s, InboundRouter::Single(events)).await;
}

/// Reads inbound frames from `s` and dispatches them via `router`.
pub async fn inbound_routed(s: impl AsyncRead + Unpin, router: InboundRouter) {
    inbound_routed_checked(s, router, None, PEER_IDLE_READ_TIMEOUT).await;
}

/// Reads inbound frames with explicit peer cert SAN URI check and idle timeout (K7, K15).
pub(crate) async fn inbound_routed_checked(
    s: impl AsyncRead + Unpin,
    router: InboundRouter,
    peer_certs: Option<&[CertificateDer<'_>]>,
    idle_timeout: Duration,
) {
    let Some((from, mut stream)) = InboundStream::new(s).read_hello().await else {
        return;
    };
    if let Some(certs) = peer_certs
        && !peer_certs_match_node_id(Some(certs), from)
    {
        return;
    }
    while let Ok(Ok(frame)) = tokio::time::timeout(idle_timeout, stream.read_frame()).await {
        if let Some(frame) = PeerFrame::decode(frame)
            && !router.dispatch(from, frame).await
        {
            return;
        }
    }
}
