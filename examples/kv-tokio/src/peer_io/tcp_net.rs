//! Tokio TCP / mTLS peer dialing, pre-auth admission control, and capped inbound listeners.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::AsyncRead;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::Sender;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::router::{InboundRouter, InboundSink};
#[cfg(all(test, not(feature = "shuttle")))]
use super::tcp::inbound_sink;
use super::tcp::{InboundStream, peer_link};
use super::tls::{TlsConfig, peer_certs_match_node_id, tls_server_name};
use super::{
    MAX_INBOUND_PEER_CONNS, MAX_PRE_AUTH_PEER_CONNS, MAX_PRE_AUTH_PER_IP, PEER_IDLE_READ_TIMEOUT,
    PEER_PRE_AUTH_TIMEOUT, Peers, Prefaced, RESERVED_SLOTS_PER_PEER,
};
use crate::node::Ev;

/// Admission limits for inbound TCP peer listeners (M4, K15).
#[derive(Debug, Clone, Copy)]
pub(crate) struct InboundPolicy {
    pub(crate) max_total: usize,
    pub(crate) max_pre_auth: usize,
    pub(crate) max_pre_auth_per_ip: usize,
    pub(crate) pre_auth_timeout: Duration,
    pub(crate) reserved_per_peer: usize,
    pub(crate) idle_timeout: Duration,
}

impl Default for InboundPolicy {
    fn default() -> Self {
        Self {
            max_total: MAX_INBOUND_PEER_CONNS,
            max_pre_auth: MAX_PRE_AUTH_PEER_CONNS,
            max_pre_auth_per_ip: MAX_PRE_AUTH_PER_IP,
            pre_auth_timeout: PEER_PRE_AUTH_TIMEOUT,
            reserved_per_peer: RESERVED_SLOTS_PER_PEER,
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
        let mut counts = self.limiter.counts.lock().expect("ip pre-auth limiter poisoned");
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
        let mut counts = self.counts.lock().expect("ip pre-auth limiter poisoned");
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
        let shared_slots = max_total.saturating_sub(total_reserved);
        Self { shared: Arc::new(Semaphore::new(shared_slots)), reserved }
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

/// Connects to a peer over Tokio TCP with `TCP_NODELAY`.
pub async fn dial_tcp(addr: SocketAddr) -> io::Result<TcpStream> {
    let s = TcpStream::connect(addr).await?;
    let _ = s.set_nodelay(true);
    Ok(s)
}

async fn dial_tcp_tls(
    addr: SocketAddr,
    peer_id: u32,
    connector: TlsConnector,
    server_name: rustls::pki_types::ServerName<'static>,
) -> io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let s = dial_tcp(addr).await?;
    let tls_stream = connector.connect(server_name, s).await?;
    if !peer_certs_match_node_id(tls_stream.get_ref().1.peer_certificates(), peer_id) {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "peer cert SAN URI mismatch"));
    }
    Ok(tls_stream)
}

/// Builds Tokio TCP (or mTLS-over-TCP) links for all peers in `addrs`.
pub fn tcp_peers(
    me: u32,
    addrs: impl IntoIterator<Item = (u32, SocketAddr)>,
    tls: Option<&TlsConfig>,
) -> (Peers, Option<SocketAddr>) {
    let mut peers = Peers::default();
    let mut listen = None;
    let connector = tls.map(|t| TlsConnector::from(t.client.clone()));
    for (id, addr) in addrs {
        if id == me {
            listen = Some(addr);
            continue;
        }
        let link = match (tls, &connector) {
            (Some(cfg), Some(conn)) => {
                let conn = conn.clone();
                let sni = tls_server_name(cfg, addr);
                peer_link(me, move || dial_tcp_tls(addr, id, conn.clone(), sni.clone()))
            }
            _ => peer_link(me, move || dial_tcp(addr)),
        };
        peers.insert(id, link);
    }
    (peers, listen)
}

/// Accepts incoming Tokio TCP (or mTLS-over-TCP) peer connections into `events`.
pub fn spawn_tcp_inbound(listener: TcpListener, events: Sender<Ev>, tls: Option<&TlsConfig>) {
    spawn_tcp_inbound_routed(listener, InboundRouter::Single(events), tls);
}

/// Accepts incoming Tokio TCP (or mTLS-over-TCP) peer connections into `router` (K7, K15).
pub fn spawn_tcp_inbound_routed(listener: TcpListener, router: InboundRouter, tls: Option<&TlsConfig>) {
    spawn_tcp_inbound_sink(listener, router, tls, []);
}

/// Accepts incoming Tokio TCP (or mTLS-over-TCP) peer connections into `router` with dedicated
/// slot reservation for `configured_peers` (M4, K7, K15).
#[cfg_attr(
    any(not(test), feature = "shuttle"),
    expect(dead_code, reason = "wired by Wave 3 callers outside Wave 1C scope")
)]
pub fn spawn_tcp_inbound_with_peers(
    listener: TcpListener,
    router: InboundRouter,
    tls: Option<&TlsConfig>,
    configured_peers: impl IntoIterator<Item = u32>,
) {
    spawn_tcp_inbound_sink(listener, router, tls, configured_peers);
}

/// Accepts incoming Tokio TCP (or mTLS-over-TCP) peer connections into `sink` with pre-auth
/// admission control and dedicated slot reservation for `configured_peers` (M4, K7, K15).
pub fn spawn_tcp_inbound_sink<S: InboundSink>(
    listener: TcpListener,
    sink: S,
    tls: Option<&TlsConfig>,
    configured_peers: impl IntoIterator<Item = u32>,
) {
    spawn_tcp_inbound_with_policy(listener, sink, tls, configured_peers, InboundPolicy::default());
}

pub(crate) fn spawn_tcp_inbound_with_policy<S: InboundSink>(
    listener: TcpListener,
    sink: S,
    tls: Option<&TlsConfig>,
    configured_peers: impl IntoIterator<Item = u32>,
    policy: InboundPolicy,
) {
    let acceptor = tls.map(|t| TlsAcceptor::from(t.server.clone()));
    let sink = Arc::new(sink);
    let pre_auth_cap = Arc::new(Semaphore::new(policy.max_pre_auth));
    let ip_limiter = IpPreAuthLimiter::new(policy.max_pre_auth_per_ip);
    let slot_pool = Arc::new(PeerSlotPool::new(policy.max_total, policy.reserved_per_peer, configured_peers));

    tokio::spawn(async move {
        loop {
            let (s, peer_addr) = match listener.accept().await {
                Ok(conn) => conn,
                Err(e) => {
                    eprintln!("peer tcp accept error: {e}");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
            };
            if !slot_pool.any_available() {
                drop(s);
                continue;
            }
            let Ok(pre_permit) = pre_auth_cap.clone().try_acquire_owned() else {
                drop(s);
                continue;
            };
            let Some(ip_permit) = ip_limiter.try_acquire(peer_addr.ip()) else {
                drop(pre_permit);
                drop(s);
                continue;
            };
            let _ = s.set_nodelay(true);
            let sink = Arc::clone(&sink);
            let slots = Arc::clone(&slot_pool);
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                handle_inbound_tcp(s, acceptor, sink, slots, pre_permit, ip_permit, policy).await;
            });
            // Let the newly spawned handshake task poll its ready socket bytes before draining
            // more queued accepts from the same burst.
            tokio::task::yield_now().await;
        }
    });
}

async fn handle_inbound_tcp<S: InboundSink>(
    s: TcpStream,
    acceptor: Option<TlsAcceptor>,
    sink: Arc<S>,
    slots: Arc<PeerSlotPool>,
    pre_permit: OwnedSemaphorePermit,
    ip_permit: IpPreAuthGuard,
    policy: InboundPolicy,
) {
    if let Some(acc) = acceptor {
        let auth = tokio::time::timeout(policy.pre_auth_timeout, async {
            let tls_stream = acc.accept(s).await.ok()?;
            let certs = tls_stream.get_ref().1.peer_certificates()?.to_vec();
            let (from, stream) = InboundStream::new(tls_stream).read_hello_unbounded().await?;
            peer_certs_match_node_id(Some(&certs), from).then_some((from, stream))
        })
        .await
        .ok()
        .flatten();
        if let Some((from, stream)) = auth {
            promote_and_read(stream, from, sink.as_ref(), &slots, pre_permit, ip_permit, policy.idle_timeout)
                .await;
        }
        return;
    }

    let auth = tokio::time::timeout(policy.pre_auth_timeout, InboundStream::new(s).read_hello_unbounded())
        .await
        .ok()
        .flatten();
    if let Some((from, stream)) = auth {
        promote_and_read(stream, from, sink.as_ref(), &slots, pre_permit, ip_permit, policy.idle_timeout)
            .await;
    }
}

async fn promote_and_read<R: AsyncRead + Unpin, S: InboundSink>(
    stream: InboundStream<R, Prefaced>,
    from: u32,
    sink: &S,
    slots: &PeerSlotPool,
    pre_permit: OwnedSemaphorePermit,
    ip_permit: IpPreAuthGuard,
    idle_timeout: Duration,
) {
    let Some(auth_permit) = slots.try_acquire(from) else {
        return;
    };
    // Release pre-auth slot before entering the long-lived authenticated read loop.
    drop(pre_permit);
    drop(ip_permit);
    let _auth_permit = auth_permit;
    stream.read_frames_into(from, sink, idle_timeout).await;
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `events`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound(listener: turmoil::net::TcpListener, events: Sender<Ev>) {
    spawn_turmoil_inbound_sink(listener, InboundRouter::Single(events));
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `router`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound_routed(listener: turmoil::net::TcpListener, router: InboundRouter) {
    spawn_turmoil_inbound_sink(listener, router);
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `sink`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound_sink<S: InboundSink>(listener: turmoil::net::TcpListener, sink: S) {
    let sink = Arc::new(sink);
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((s, _)) => {
                    tokio::spawn(inbound_sink(s, Arc::clone(&sink)));
                }
                Err(_) => tokio::task::yield_now().await,
            }
        }
    });
}
