//! Transport-agnostic outbound lane state machine, batch coalescing, paced chunking, and
//! tracked bulk snapshot delivery shared across TCP and QUIC adapters.

use std::io;

use bytes::Bytes;
use tokio::sync::mpsc as tmpsc;

use super::{
    BULK_CHUNK, Backoff, BulkItem, BulkPayload, DialMode, FramePacing, PeerFrame, PriorityRx, STALL,
};

pub(super) const MAX_BATCH_FRAMES: usize = 64;
pub(super) const MAX_BATCH_BYTES: usize = 256 << 10;

/// Transport dialer/opener producing an authenticated [`LaneStream`].
pub(super) trait Lane {
    type Stream: LaneStream;

    /// Connects (if needed) and completes preface/hello exchange, returning `None` on stall or error.
    async fn connect(&mut self) -> Option<Self::Stream>;
}

/// Connected and prefaced outbound stream supporting unpaced batches and paced bulk writes.
pub(super) trait LaneStream {
    /// Writes `batch` as an unpaced write and flushes within [`STALL`].
    async fn send_unpaced_batch(&mut self, batch: &[PeerFrame]) -> bool;

    /// Writes a small frame wire header before paced payload chunks within [`STALL`].
    async fn write_header(&mut self, hdr: &[u8]) -> bool;

    /// Writes one paced payload chunk and flushes within [`STALL`].
    async fn write_paced_chunk(&mut self, chunk: Bytes) -> bool;

    /// Flushes any buffered writes after a paced transfer within [`STALL`].
    async fn flush(&mut self) -> bool;

    /// Gracefully finishes the stream when the outbound channel closes.
    fn finish(self)
    where
        Self: Sized,
    {
    }

    /// Abandons or invalidates the stream/connection after a write error or stall.
    async fn abandon(self)
    where
        Self: Sized,
    {
    }
}

/// Returns `Some(v)` if `io` finished, successfully, within [`STALL`].
pub(super) async fn within_stall_val<T>(io: impl Future<Output = io::Result<T>>) -> Option<T> {
    tokio::time::timeout(STALL, io).await.ok().and_then(Result::ok)
}

/// Whether `io` finished, successfully, within [`STALL`].
pub(super) async fn within_stall(io: impl Future<Output = io::Result<()>>) -> bool {
    within_stall_val(io).await.is_some()
}

async fn send_paced_bytes(stream: &mut impl LaneStream, bytes: Bytes) -> bool {
    let mut off = 0;
    while off < bytes.len() {
        let end = (off + BULK_CHUNK).min(bytes.len());
        let chunk = bytes.slice(off..end);
        let started = tokio::time::Instant::now();
        if !stream.write_paced_chunk(chunk).await {
            return false;
        }
        tokio::time::sleep(started.elapsed()).await;
        off = end;
    }
    true
}

async fn send_paced_frame(stream: &mut impl LaneStream, frame: &PeerFrame) -> bool {
    let hdr = frame.wire_header();
    if !stream.write_header(&hdr).await {
        return false;
    }
    let (head, tail) = frame.as_bytes_parts();
    send_paced_bytes(stream, head).await && send_paced_bytes(stream, tail).await
}

async fn send_batch(
    stream: &mut impl LaneStream,
    rx: &mut PriorityRx,
    first: PeerFrame,
    pacing: FramePacing,
) -> bool {
    if pacing == FramePacing::Paced {
        if !send_paced_frame(stream, &first).await {
            return false;
        }
        while let Some(frame) = rx.try_recv() {
            if !send_paced_frame(stream, &frame).await {
                return false;
            }
        }
        return stream.flush().await;
    }
    let mut batch = Vec::with_capacity(16);
    let mut total = first.payload_len();
    batch.push(first);
    while batch.len() < MAX_BATCH_FRAMES && total < MAX_BATCH_BYTES {
        let Some(frame) = rx.try_recv() else { break };
        total += frame.payload_len();
        batch.push(frame);
    }
    stream.send_unpaced_batch(&batch).await
}

async fn send_bulk_payload(stream: &mut impl LaneStream, payload: &BulkPayload) -> bool {
    match payload {
        BulkPayload::Frame(frame) => send_paced_frame(stream, frame).await && stream.flush().await,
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
                if !send_paced_frame(stream, &frame).await {
                    return false;
                }
                offset = end;
            }
            stream.flush().await
        }
    }
}

enum OutboundState {
    /// Idle until the first queued frame arrives (`DialMode::Lazy`).
    Idle,
    /// Ready to dial; carries an unsent frame if dequeued while idle or before handshake.
    Dialing { pending: Option<PeerFrame>, backoff: Backoff },
}

/// Runs a prioritized outbound frame lane with lazy/eager dialing, batching, and backoff.
pub(super) async fn run_frame_lane<L: Lane>(
    mut lane: L,
    mut rx: PriorityRx,
    pacing: FramePacing,
    dial: DialMode,
) {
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
                if let Some(mut stream) = lane.connect().await {
                    let mut ok = true;
                    if let Some(frame) = pending.take() {
                        ok = send_batch(&mut stream, &mut rx, frame, pacing).await;
                        if ok {
                            backoff.reset();
                        }
                    }
                    if ok {
                        loop {
                            let Some(frame) = rx.recv().await else {
                                stream.finish();
                                return;
                            };
                            if !send_batch(&mut stream, &mut rx, frame, pacing).await {
                                stream.abandon().await;
                                break;
                            }
                            backoff.reset();
                        }
                    } else {
                        stream.abandon().await;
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

/// Runs a paced bulk snapshot lane, dropping tracked permit guards only after flush or on dial failure.
pub(super) async fn run_bulk_lane<L: Lane>(mut lane: L, mut rx: tmpsc::Receiver<BulkItem>) {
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
        if let Some(mut stream) = lane.connect().await {
            if send_bulk_payload(&mut stream, &first.payload).await {
                drop(first.guard);
                backoff.reset();
                loop {
                    let Some(item) = rx.recv().await else {
                        stream.finish();
                        return;
                    };
                    if !send_bulk_payload(&mut stream, &item.payload).await {
                        stream.abandon().await;
                        break;
                    }
                    drop(item.guard);
                    backoff.reset();
                }
            } else {
                stream.abandon().await;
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

/// Spawns the 4 prioritized outbound lanes (`Control`, `Consensus`, `Bulk`, `Snapshot`) for one peer.
pub(super) fn spawn_peer_link<FF, BF>(
    make_frame: impl Fn(super::StreamRole, PriorityRx) -> FF,
    make_bulk: impl FnOnce(tmpsc::Receiver<BulkItem>) -> BF,
) -> super::PeerLink
where
    FF: Future<Output = ()> + Send + 'static,
    BF: Future<Output = ()> + Send + 'static,
{
    let (hi_ctrl, hi_ctrl_rx) = tmpsc::channel(super::HI_QUEUE);
    let (ctrl, ctrl_rx) = tmpsc::channel(super::MSG_QUEUE);
    tokio::spawn(make_frame(super::StreamRole::QuicControl, PriorityRx::new(Some(hi_ctrl_rx), ctrl_rx)));
    let (hi_msgs, hi_msgs_rx) = tmpsc::channel(super::HI_QUEUE);
    let (msgs, msgs_rx) = tmpsc::channel(super::MSG_QUEUE);
    tokio::spawn(make_frame(super::StreamRole::QuicConsensus, PriorityRx::new(Some(hi_msgs_rx), msgs_rx)));
    let (hi_data, hi_data_rx) = tmpsc::channel(super::HI_DATA_QUEUE);
    let (data, data_rx) = tmpsc::channel(super::DATA_QUEUE);
    tokio::spawn(make_frame(super::StreamRole::QuicBulk, PriorityRx::new(Some(hi_data_rx), data_rx)));
    let (bulk, bulk_rx) = tmpsc::channel(super::BULK_QUEUE);
    tokio::spawn(make_bulk(bulk_rx));
    super::PeerLink::new_prioritized(hi_ctrl, ctrl, hi_msgs, msgs, hi_data, data, bulk)
}
