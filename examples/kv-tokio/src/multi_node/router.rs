//! Zero-copy inbound shard router dispatching peer frames directly to owning shard workers.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::mpsc as tmpsc;

use super::ShardEv;
use crate::peer_io::PeerFrame;
use crate::peer_io::router::{InboundSink, peer_frame_matches_sender, target_shard_for_frame};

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
    #[cfg(all(test, not(feature = "shuttle")))]
    #[must_use]
    pub fn target_shard(frame: &PeerFrame, num_shards: usize) -> Option<usize> {
        target_shard_for_frame(frame, num_shards)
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
        let Some(idx) = target_shard_for_frame(&frame, self.shards.len()) else {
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

impl InboundSink for ShardRouter {
    fn deliver(&self, from: u32, frame: PeerFrame) -> impl Future<Output = bool> + Send {
        self.dispatch(from, frame)
    }
}
