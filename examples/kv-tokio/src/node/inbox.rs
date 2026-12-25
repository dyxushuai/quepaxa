//! Wakeable bounded event inbox for the replica event loop thread.

use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;
use tokio::sync::{mpsc as tmpsc, oneshot};

use crate::bell::Bell;
use crate::client::{Cmd, Reply};
use crate::kv::Kv;
use crate::peer_io::PeerFrame;
use crate::peer_io::router::{InboundSink, peer_frame_matches_sender};

#[derive(Debug)]
pub enum Ev {
    Peer {
        from: u32,
        frame: PeerFrame,
    },
    Client {
        cmd: Cmd,
        reply: oneshot::Sender<Reply>,
    },
    /// A background snapshot write finished: `Ok(false)` if a newer snapshot won.
    SnapshotSaved {
        through: u64,
        core: Bytes,
        bytes: Bytes,
        saved: Result<bool, String>,
    },
    /// A background peer snapshot write finished: `Ok(false)` if a newer snapshot won.
    PeerSnapshotSaved {
        through: u64,
        core: Bytes,
        kv: Kv,
        bytes: Bytes,
        saved: Result<bool, String>,
    },
    /// The writer thread has reports in `Written`.
    Written,
    /// Graceful loop shutdown signal (K12).
    Shutdown,
}

impl From<(Cmd, oneshot::Sender<Reply>)> for Ev {
    fn from((cmd, reply): (Cmd, oneshot::Sender<Reply>)) -> Self {
        Self::Client { cmd, reply }
    }
}

/// How many queued events are handled before their persists are flushed together.
pub const GROUP: usize = 512;

pub enum Received {
    /// At least one event, in the batch.
    Events,
    Timeout,
    /// Every sender is gone.
    Closed,
}

/// [`InboundSink`] forwarding authenticated single-group peer frames to [`Ev::Peer`].
#[derive(Clone)]
pub(crate) struct PeerSink(pub(crate) tmpsc::Sender<Ev>);

impl InboundSink for PeerSink {
    async fn deliver(&self, from: u32, frame: PeerFrame) -> bool {
        if !peer_frame_matches_sender(from, &frame) {
            return true;
        }
        self.0.send(Ev::Peer { from, frame }).await.is_ok()
    }
}

/// The event loop's end of the bounded event queue. IO tasks await room in it (`send`), so
/// a busy loop holds them back without polling; the loop sleeps while the queue is empty,
/// and the queue's waker rings the bell to wake it.
pub struct Inbox {
    rx: tmpsc::Receiver<Ev>,
    bell: std::sync::Arc<Bell>,
    waker: Waker,
}

impl Inbox {
    pub fn new(rx: tmpsc::Receiver<Ev>) -> Self {
        let bell = std::sync::Arc::new(Bell::default());
        Self { rx, waker: Waker::from(bell.clone()), bell }
    }

    /// Up to `GROUP + 1` queued events into `batch`, waiting for the first until `until`
    /// (for ever if `None`). Taken together, their queue slots are released at once: one
    /// wake-up of the senders waiting for room rather than one per event.
    pub fn recv(&mut self, until: Option<Instant>, batch: &mut Vec<Ev>) -> Received {
        let mut cx = Context::from_waker(&self.waker);
        // No spinning before the wait: measured, it cost CPU at low load and throughput at
        // overload, where the loop shares its CPUs with the IO workers it waits on.
        loop {
            match self.rx.poll_recv_many(&mut cx, batch, GROUP + 1) {
                Poll::Ready(0) => return Received::Closed,
                Poll::Ready(_) => return Received::Events,
                Poll::Pending if until.is_some_and(|t| t <= Instant::now()) => return Received::Timeout,
                Poll::Pending => self.bell.wait(until),
            }
        }
    }
}
