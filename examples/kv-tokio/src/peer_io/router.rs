//! Zero-copy inbound shard routing via `quepaxa::peek_header` and 4-level QoS outbound batching.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::mpsc as tmpsc;

use super::{PeerFrame, Peers};
use crate::multi_node::ShardEv;
use crate::node::Ev;

/// Zero-copy router dispatching inbound peer frames straight to their owning shard worker.
#[derive(Clone, Debug)]
pub struct ShardRouter {
    shards: Arc<Vec<tmpsc::Sender<ShardEv>>>,
    dropped_inbound: Arc<AtomicU64>,
}

impl ShardRouter {
    /// Builds a [`ShardRouter`] targeting `shards` (`shards.len() >= 1`).
    #[must_use]
    pub fn new(shards: Vec<tmpsc::Sender<ShardEv>>) -> Self {
        Self { shards: Arc::new(shards), dropped_inbound: Arc::new(AtomicU64::new(0)) }
    }

    /// Total inbound frames dropped via non-blocking `try_send` when a target shard queue was full.
    #[cfg(all(test, not(feature = "shuttle")))]
    #[must_use]
    pub fn dropped_inbound(&self) -> u64 {
        self.dropped_inbound.load(Ordering::Relaxed)
    }

    /// Computes the owning shard index for `frame` without decoding packet bodies.
    #[must_use]
    pub fn target_shard(frame: &PeerFrame, num_shards: usize) -> Option<usize> {
        if num_shards == 0 {
            return None;
        }
        match frame {
            PeerFrame::Msg(f) => {
                let hdr = if f.tail().is_empty() {
                    quepaxa::peek_header(f.head())
                } else {
                    quepaxa::peek_header(&f.to_bytes())
                }?;
                Some(quepaxa_multi::shard_for(hdr.cluster_id, num_shards))
            }
            PeerFrame::GroupSnapshotRequest { cluster_id, .. }
            | PeerFrame::GroupSnapshot { cluster_id, .. }
            | PeerFrame::GroupSnapshotChunk { cluster_id, .. } => {
                Some(quepaxa_multi::shard_for(*cluster_id, num_shards))
            }
            PeerFrame::SnapshotRequest | PeerFrame::Snapshot(_) => None,
        }
    }

    /// Dispatches `frame` from `from` directly to the owning shard's bounded channel via non-blocking
    /// `try_send` so one full shard never head-of-line blocks sibling shards (K8).
    ///
    /// Drops `PeerFrame::Msg` frames whose inner `PacketHeader.from` disagrees with the
    /// authenticated `from` sender (C1), and returns `false` only if the target shard channel
    /// has shut down.
    pub async fn dispatch(&self, from: u32, frame: PeerFrame) -> bool {
        if !peer_frame_matches_sender(from, &frame) {
            self.dropped_inbound.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        let Some(idx) = Self::target_shard(&frame, self.shards.len()) else {
            return true;
        };
        let Some(tx) = self.shards.get(idx) else {
            return true;
        };
        match tx.try_send(ShardEv::Peer { from, frame }) {
            Ok(()) => true,
            Err(tmpsc::error::TrySendError::Full(_)) => {
                self.dropped_inbound.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(tmpsc::error::TrySendError::Closed(_)) => false,
        }
    }
}

/// Verifies that a [`PeerFrame::Msg`]'s inner `PacketHeader.from` matches the authenticated
/// connection/stream peer `from`; non-`Msg` frames and unparseable frames pass through for
/// downstream protocol validation.
#[must_use]
pub fn peer_frame_matches_sender(from: u32, frame: &PeerFrame) -> bool {
    let PeerFrame::Msg(f) = frame else {
        return true;
    };
    let hdr = if f.tail().is_empty() {
        quepaxa::peek_header(f.head())
    } else {
        quepaxa::peek_header(&f.to_bytes())
    };
    hdr.is_none_or(|h| h.from.0 == from)
}

/// Decoupled inbound peer-frame sink implemented by runtime event loops and shard routers.
///
/// Transport listeners (`tcp_net`, `quic`) accept [`InboundSink`] so `peer_io` does not need to
/// depend on concrete `Node` or `MultiNode` event types.
pub trait InboundSink: Send + Sync + 'static {
    /// Delivers a decoded [`PeerFrame`] from authenticated peer `from`.
    /// Returns `false` only if the sink has shut down and the inbound stream should close.
    fn deliver(&self, from: u32, frame: PeerFrame) -> impl Future<Output = bool> + Send;
}

impl<T: InboundSink + ?Sized> InboundSink for Arc<T> {
    fn deliver(&self, from: u32, frame: PeerFrame) -> impl Future<Output = bool> + Send {
        (**self).deliver(from, frame)
    }
}

impl InboundSink for ShardRouter {
    fn deliver(&self, from: u32, frame: PeerFrame) -> impl Future<Output = bool> + Send {
        self.dispatch(from, frame)
    }
}

/// Inbound frame dispatch target supporting both legacy single-group `Node` and multi-shard pools.
#[derive(Clone, Debug)]
pub enum InboundRouter {
    /// Single-group `Node` event channel.
    Single(tmpsc::Sender<Ev>),
    /// Multi-shard lock-free `ShardRouter`.
    Multi(ShardRouter),
}

impl InboundRouter {
    /// Routes a decoded [`PeerFrame`] from `from`; drops sender-spoofed `Msg` frames and
    /// returns `false` if the receiver closed.
    pub async fn dispatch(&self, from: u32, frame: PeerFrame) -> bool {
        match self {
            Self::Single(tx) => {
                if !peer_frame_matches_sender(from, &frame) {
                    return true;
                }
                tx.send(Ev::Peer { from, frame }).await.is_ok()
            }
            Self::Multi(router) => router.dispatch(from, frame).await,
        }
    }
}

impl InboundSink for InboundRouter {
    fn deliver(&self, from: u32, frame: PeerFrame) -> impl Future<Output = bool> + Send {
        self.dispatch(from, frame)
    }
}

/// Routes a multi-group [`quepaxa_multi::OutboundBatch`] into the peer's 4-level QoS queues
/// (`Control` -> `ctrl`, `Consensus` -> `msgs`, `Bulk` -> `data`), honoring `high_priority` (K9).
pub fn send_outbound_batch(peers: &Peers, batch: quepaxa_multi::OutboundBatch) {
    let Some(link) = peers.get(batch.to.0) else {
        return;
    };
    let class = batch.class;
    let high_priority = batch.high_priority;
    for frame in batch.frames {
        link.send_on_priority(PeerFrame::Msg(frame), class, high_priority);
    }
}
