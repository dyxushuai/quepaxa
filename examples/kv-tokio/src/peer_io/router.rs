//! Zero-copy inbound shard target inspection, [`InboundSink`] trait, and 4-level QoS outbound batching.

use std::sync::Arc;

use super::{PeerFrame, Peers};

/// Computes the owning shard index for `frame` without decoding packet bodies.
#[must_use]
pub fn target_shard_for_frame(frame: &PeerFrame, num_shards: usize) -> Option<usize> {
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
