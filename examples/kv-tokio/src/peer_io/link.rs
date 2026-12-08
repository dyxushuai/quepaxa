//! Prioritized outbound peer queues, tracked bulk snapshot guards, and peer registry.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tokio::sync::mpsc::{self as tmpsc, Sender};

use super::PeerFrame;

/// Opaque RAII guard dropped after a tracked bulk snapshot transfer finishes socket transmission (K11).
pub type BulkPermitGuard = std::sync::Arc<dyn Send + Sync>;

/// Payload carried by one tracked bulk transfer item.
pub enum BulkPayload {
    /// Single snapshot frame.
    Frame(PeerFrame),
    /// Multi-chunk snapshot streamed asynchronously without dropping on `BULK_QUEUE` (K6).
    Chunked { cluster_id: [u8; 16], through: u64, data: Bytes, chunk_bytes: usize },
}

/// Queued bulk transfer paired with an optional transmission-completion guard.
pub struct BulkItem {
    pub payload: BulkPayload,
    pub guard: Option<BulkPermitGuard>,
}

impl BulkItem {
    /// Wraps a single bulk frame with an optional permit guard.
    pub fn single(frame: PeerFrame, guard: Option<BulkPermitGuard>) -> Self {
        Self { payload: BulkPayload::Frame(frame), guard }
    }

    /// Wraps a multi-chunk snapshot transfer with an optional permit guard.
    pub fn chunked(
        cluster_id: [u8; 16],
        through: u64,
        data: Bytes,
        chunk_bytes: usize,
        guard: Option<BulkPermitGuard>,
    ) -> Self {
        Self { payload: BulkPayload::Chunked { cluster_id, through, data, chunk_bytes }, guard }
    }
}

/// Prioritized `(high, normal)` receiver draining high-priority group frames ahead of normal ones (K9).
pub(crate) struct PriorityRx {
    pub(crate) hi: Option<tmpsc::Receiver<PeerFrame>>,
    pub(crate) lo: tmpsc::Receiver<PeerFrame>,
}

impl PriorityRx {
    pub(crate) fn new(hi: Option<tmpsc::Receiver<PeerFrame>>, lo: tmpsc::Receiver<PeerFrame>) -> Self {
        Self { hi, lo }
    }

    pub(crate) async fn recv(&mut self) -> Option<PeerFrame> {
        if let Some(hi) = &mut self.hi {
            if let Ok(frame) = hi.try_recv() {
                return Some(frame);
            }
            tokio::select! {
                biased;
                res = hi.recv() => match res {
                    Some(frame) => Some(frame),
                    None => {
                        self.hi = None;
                        self.lo.recv().await
                    }
                },
                res = self.lo.recv() => res,
            }
        } else {
            self.lo.recv().await
        }
    }

    pub(crate) fn try_recv(&mut self) -> Option<PeerFrame> {
        if let Some(hi) = &mut self.hi
            && let Ok(frame) = hi.try_recv()
        {
            return Some(frame);
        }
        self.lo.try_recv().ok()
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.lo.is_closed() && self.hi.as_ref().is_none_or(tmpsc::Receiver::is_closed)
    }
}

/// The bounded queues to one peer, each drained onto its own connection or QUIC stream.
#[derive(Debug)]
pub struct PeerLink {
    hi_ctrl: Option<Sender<PeerFrame>>,
    ctrl: Sender<PeerFrame>,
    hi_msgs: Option<Sender<PeerFrame>>,
    msgs: Sender<PeerFrame>,
    hi_data: Option<Sender<PeerFrame>>,
    data: Sender<PeerFrame>,
    bulk_tracked: Option<Sender<BulkItem>>,
    bulk: Sender<PeerFrame>,
    /// Bytes queued onto this link, 4-byte length prefixes included; dropped frames are not.
    sent: AtomicU64,
}

impl PeerLink {
    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn new(
        ctrl: Sender<PeerFrame>,
        msgs: Sender<PeerFrame>,
        data: Sender<PeerFrame>,
        bulk: Sender<PeerFrame>,
    ) -> Self {
        Self {
            hi_ctrl: None,
            ctrl,
            hi_msgs: None,
            msgs,
            hi_data: None,
            data,
            bulk_tracked: None,
            bulk,
            sent: AtomicU64::new(0),
        }
    }

    pub(crate) fn new_prioritized(
        hi_ctrl: Sender<PeerFrame>,
        ctrl: Sender<PeerFrame>,
        hi_msgs: Sender<PeerFrame>,
        msgs: Sender<PeerFrame>,
        hi_data: Sender<PeerFrame>,
        data: Sender<PeerFrame>,
        bulk_tracked: Sender<BulkItem>,
    ) -> Self {
        let (dead_bulk, _) = tmpsc::channel(1);
        Self {
            hi_ctrl: Some(hi_ctrl),
            ctrl,
            hi_msgs: Some(hi_msgs),
            msgs,
            hi_data: Some(hi_data),
            data,
            bulk_tracked: Some(bulk_tracked),
            bulk: dead_bulk,
            sent: AtomicU64::new(0),
        }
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
        self.send_on_priority(frame, class, false);
    }

    /// Queues `frame` honoring `high_priority` isolation (K9).
    pub fn send_on_priority(&self, frame: PeerFrame, class: quepaxa::OutboundClass, high_priority: bool) {
        if matches!(
            frame,
            PeerFrame::Snapshot(_) | PeerFrame::GroupSnapshot { .. } | PeerFrame::GroupSnapshotChunk { .. }
        ) {
            self.send_bulk_tracked(frame, None);
            return;
        }
        let queue = match (class, high_priority) {
            (quepaxa::OutboundClass::Control, true) => self.hi_ctrl.as_ref().unwrap_or(&self.ctrl),
            (quepaxa::OutboundClass::Control, false) => &self.ctrl,
            (quepaxa::OutboundClass::Bulk, true) => self.hi_data.as_ref().unwrap_or(&self.data),
            (quepaxa::OutboundClass::Bulk, false) => &self.data,
            (_, true) => self.hi_msgs.as_ref().unwrap_or(&self.msgs),
            (_, false) => &self.msgs,
        };
        let len = 4 + frame.payload_len() as u64;
        if queue.try_send(frame).is_ok() {
            self.sent.fetch_add(len, Ordering::Relaxed);
        }
    }

    /// Queues a bulk snapshot frame paired with a socket-transmission `guard` (K11).
    pub fn send_bulk_tracked(&self, frame: PeerFrame, guard: Option<BulkPermitGuard>) -> bool {
        let len = 4 + frame.payload_len() as u64;
        if let Some(tx) = &self.bulk_tracked {
            if tx.try_send(BulkItem::single(frame, guard)).is_ok() {
                self.sent.fetch_add(len, Ordering::Relaxed);
                return true;
            }
            false
        } else if self.bulk.try_send(frame).is_ok() {
            drop(guard);
            self.sent.fetch_add(len, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Queues a chunked snapshot stream without dropping chunks on `BULK_QUEUE` (K6, K11).
    pub fn send_bulk_chunks_tracked(
        &self,
        cluster_id: [u8; 16],
        through: u64,
        data: Bytes,
        chunk_bytes: usize,
        guard: Option<BulkPermitGuard>,
    ) -> bool {
        let len = data.len() as u64;
        if let Some(tx) = &self.bulk_tracked {
            let item = BulkItem::chunked(cluster_id, through, data, chunk_bytes.max(1), guard);
            if tx.try_send(item).is_ok() {
                self.sent.fetch_add(len, Ordering::Relaxed);
                return true;
            }
            return false;
        }
        false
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

    pub fn send_bulk_tracked(&self, to: u32, frame: PeerFrame, guard: Option<BulkPermitGuard>) -> bool {
        self.links.get(&to).is_some_and(|p| p.send_bulk_tracked(frame, guard))
    }

    pub fn send_bulk_chunks_tracked(
        &self,
        to: u32,
        cluster_id: [u8; 16],
        through: u64,
        data: Bytes,
        chunk_bytes: usize,
        guard: Option<BulkPermitGuard>,
    ) -> bool {
        self.links
            .get(&to)
            .is_some_and(|p| p.send_bulk_chunks_tracked(cluster_id, through, data, chunk_bytes, guard))
    }

    pub fn egress_summary(&self) -> String {
        let mut egress: Vec<_> =
            self.links.iter().map(|(id, p)| (*id, p.sent.load(Ordering::Relaxed))).collect();
        egress.sort_unstable();
        let parts: Vec<String> = egress.iter().map(|(id, b)| format!("{id}={b}")).collect();
        parts.join(",")
    }
}
