//! Inbound QUIC admission control: pre-auth global/per-IP caps, reserved peer slots, and
//! per-connection unidirectional stream limits (KV-H6).

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quinn::{Connection, Endpoint, Incoming, RecvStream};
use rustls::pki_types::CertificateDer;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::super::router::InboundSink;
use super::super::tls::peer_certs_match_node_id;
use super::super::{
    FrameSlab, MAX_INBOUND_PEER_CONNS, MAX_PRE_AUTH_PEER_CONNS, MAX_PRE_AUTH_PER_IP, PEER_IDLE_READ_TIMEOUT,
    PEER_PRE_AUTH_TIMEOUT, QXTP_LEN, RESERVED_SLOTS_PER_PEER, decode_preface,
};

/// Maximum concurrent unidirectional streams accepted per inbound QUIC peer connection.
pub const MAX_QUIC_UNI_STREAMS_PER_CONN: usize = 32;

#[derive(Debug, Clone, Copy)]
pub(crate) struct QuicInboundPolicy {
    pub(crate) max_total: usize,
    pub(crate) max_pre_auth: usize,
    pub(crate) max_pre_auth_per_ip: usize,
    pub(crate) pre_auth_timeout: Duration,
    pub(crate) reserved_per_peer: usize,
    pub(crate) max_uni_streams: usize,
    pub(crate) idle_timeout: Duration,
}

impl Default for QuicInboundPolicy {
    fn default() -> Self {
        Self {
            max_total: MAX_INBOUND_PEER_CONNS,
            max_pre_auth: MAX_PRE_AUTH_PEER_CONNS,
            max_pre_auth_per_ip: MAX_PRE_AUTH_PER_IP,
            pre_auth_timeout: PEER_PRE_AUTH_TIMEOUT,
            reserved_per_peer: RESERVED_SLOTS_PER_PEER,
            max_uni_streams: MAX_QUIC_UNI_STREAMS_PER_CONN,
            idle_timeout: PEER_IDLE_READ_TIMEOUT,
        }
    }
}

struct IpPreAuthLimiter {
    max_per_ip: usize,
    counts: Mutex<HashMap<IpAddr, usize>>,
}

struct IpPreAuthGuard {
    limiter: Arc<IpPreAuthLimiter>,
    ip: IpAddr,
}

impl Drop for IpPreAuthGuard {
    fn drop(&mut self) {
        let mut counts = self.limiter.counts.lock().expect("quic ip pre-auth limiter poisoned");
        if let Some(count) = counts.get_mut(&self.ip) {
            if *count <= 1 {
                counts.remove(&self.ip);
            } else {
                *count -= 1;
            }
        }
    }
}

impl IpPreAuthLimiter {
    fn new(max_per_ip: usize) -> Arc<Self> {
        Arc::new(Self { max_per_ip, counts: Mutex::new(HashMap::new()) })
    }

    fn try_acquire(self: &Arc<Self>, ip: IpAddr) -> Option<IpPreAuthGuard> {
        if self.max_per_ip == 0 {
            return None;
        }
        let mut counts = self.counts.lock().expect("quic ip pre-auth limiter poisoned");
        let count = counts.entry(ip).or_insert(0);
        if *count >= self.max_per_ip {
            return None;
        }
        *count += 1;
        Some(IpPreAuthGuard { limiter: Arc::clone(self), ip })
    }
}

struct PeerSlotPool {
    shared: Arc<Semaphore>,
    reserved: HashMap<u32, Arc<Semaphore>>,
}

impl PeerSlotPool {
    fn new(
        max_total: usize,
        reserved_per_peer: usize,
        configured_peers: impl IntoIterator<Item = u32>,
    ) -> Self {
        let mut ids: Vec<u32> = configured_peers.into_iter().collect();
        ids.sort_unstable();
        ids.dedup();
        let mut reserved = HashMap::new();
        let mut total_reserved = 0usize;
        if !ids.is_empty() && reserved_per_peer > 0 && max_total > 1 {
            let budget = (max_total / 2).max(ids.len().min(max_total));
            let per_peer = (budget / ids.len()).min(reserved_per_peer);
            if per_peer > 0 {
                for id in ids {
                    reserved.insert(id, Arc::new(Semaphore::new(per_peer)));
                    total_reserved += per_peer;
                }
            }
        }
        Self { shared: Arc::new(Semaphore::new(max_total.saturating_sub(total_reserved))), reserved }
    }

    fn try_acquire(&self, peer_id: u32) -> Option<OwnedSemaphorePermit> {
        if let Some(peer_sem) = self.reserved.get(&peer_id)
            && let Ok(permit) = peer_sem.clone().try_acquire_owned()
        {
            return Some(permit);
        }
        self.shared.clone().try_acquire_owned().ok()
    }

    fn any_available(&self) -> bool {
        self.shared.available_permits() > 0 || self.reserved.values().any(|s| s.available_permits() > 0)
    }
}

async fn read_quic_preface(conn: &Connection, recv: &mut RecvStream) -> Option<u32> {
    let mut hdr = [0u8; QXTP_LEN + 4];
    recv.read_exact(&mut hdr).await.ok()?;
    let preface: &[u8; QXTP_LEN] = hdr[..QXTP_LEN].try_into().expect("8 bytes");
    let Ok(role) = decode_preface(preface) else {
        conn.close(0u32.into(), b"invalid QXTP preface");
        return None;
    };
    if !role.is_quic() {
        conn.close(0u32.into(), b"unexpected QXTP stream role");
        return None;
    }
    let from = u32::from_le_bytes(hdr[QXTP_LEN..].try_into().expect("4 bytes"));
    let certs = conn.peer_identity().and_then(|id| id.downcast::<Vec<CertificateDer<'static>>>().ok());
    if !peer_certs_match_node_id(certs.as_deref().map(|v| &**v), from) {
        conn.close(0u32.into(), b"peer cert SAN URI mismatch");
        return None;
    }
    Some(from)
}

async fn handle_uni_stream<S: InboundSink>(
    conn: Connection,
    mut recv: RecvStream,
    sink: Arc<S>,
    auth_from: u32,
    pre_auth_timeout: Duration,
    idle_timeout: Duration,
) {
    let Ok(Some(from)) = tokio::time::timeout(pre_auth_timeout, read_quic_preface(&conn, &mut recv)).await
    else {
        return;
    };
    if from != auth_from {
        conn.close(0u32.into(), b"peer node id mismatch");
        return;
    }
    FrameSlab::new().read_frames_into(&mut recv, from, &*sink, idle_timeout).await;
}

async fn handle_inbound_quic<S: InboundSink>(
    incoming: Incoming,
    sink: Arc<S>,
    slots: Arc<PeerSlotPool>,
    pre_permit: OwnedSemaphorePermit,
    ip_permit: IpPreAuthGuard,
    policy: QuicInboundPolicy,
) {
    let deadline = tokio::time::Instant::now() + policy.pre_auth_timeout;
    let Ok(Ok(conn)) = tokio::time::timeout_at(deadline, incoming).await else { return };
    let auth = tokio::time::timeout_at(deadline, async {
        let mut recv = conn.accept_uni().await.ok()?;
        let from = read_quic_preface(&conn, &mut recv).await?;
        Some((from, recv))
    })
    .await
    .ok()
    .flatten();
    let Some((auth_from, mut first_recv)) = auth else {
        conn.close(0u32.into(), b"pre-auth timeout or invalid preface");
        return;
    };
    let Some(auth_permit) = slots.try_acquire(auth_from) else {
        conn.close(0u32.into(), b"peer connection limit reached");
        return;
    };
    drop(pre_permit);
    drop(ip_permit);
    let _auth_permit = auth_permit;

    let uni_cap = Arc::new(Semaphore::new(policy.max_uni_streams));
    if let Ok(uni_permit) = uni_cap.clone().try_acquire_owned() {
        let c = conn.clone();
        let s = Arc::clone(&sink);
        tokio::spawn(async move {
            let _uni_permit = uni_permit;
            FrameSlab::new().read_frames_into(&mut first_recv, auth_from, &*s, policy.idle_timeout).await;
            drop(c);
        });
    }
    loop {
        let uni_permit = tokio::select! {
            _ = conn.closed() => break,
            res = uni_cap.clone().acquire_owned() => match res {
                Ok(p) => p,
                Err(_) => break,
            }
        };
        let Ok(recv) = conn.accept_uni().await else { break };
        let c = conn.clone();
        let s = Arc::clone(&sink);
        tokio::spawn(async move {
            let _uni_permit = uni_permit;
            handle_uni_stream(c, recv, s, auth_from, policy.pre_auth_timeout, policy.idle_timeout).await;
        });
    }
}

pub(crate) fn spawn_quic_inbound_with_policy<S: InboundSink>(
    endpoint: Endpoint,
    sink: S,
    configured_peers: impl IntoIterator<Item = u32>,
    policy: QuicInboundPolicy,
) {
    let sink = Arc::new(sink);
    let pre_auth_cap = Arc::new(Semaphore::new(policy.max_pre_auth));
    let ip_limiter = IpPreAuthLimiter::new(policy.max_pre_auth_per_ip);
    let slot_pool = Arc::new(PeerSlotPool::new(policy.max_total, policy.reserved_per_peer, configured_peers));

    tokio::spawn(async move {
        while let Some(incoming) = endpoint.accept().await {
            if !slot_pool.any_available() {
                incoming.refuse();
                continue;
            }
            let Ok(pre_permit) = pre_auth_cap.clone().try_acquire_owned() else {
                incoming.refuse();
                continue;
            };
            let Some(ip_permit) = ip_limiter.try_acquire(incoming.remote_address().ip()) else {
                drop(pre_permit);
                incoming.refuse();
                continue;
            };
            let sink = Arc::clone(&sink);
            let slots = Arc::clone(&slot_pool);
            tokio::spawn(handle_inbound_quic(incoming, sink, slots, pre_permit, ip_permit, policy));
        }
    });
}
