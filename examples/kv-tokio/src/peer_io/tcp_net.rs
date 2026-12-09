//! Tokio TCP / mTLS peer dialing and capped inbound listener spawning.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::Sender;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::router::InboundRouter;
use super::tcp::{inbound_routed, inbound_routed_checked, peer_link};
use super::tls::{TlsConfig, peer_certs_match_node_id, tls_server_name};
use super::{MAX_INBOUND_PEER_CONNS, PEER_IDLE_READ_TIMEOUT, Peers, STALL};
use crate::node::Ev;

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
    let acceptor = tls.map(|t| TlsAcceptor::from(t.server.clone()));
    let conn_cap = Arc::new(Semaphore::new(MAX_INBOUND_PEER_CONNS));
    tokio::spawn(async move {
        loop {
            let s = match listener.accept().await {
                Ok((s, _)) => s,
                Err(e) => {
                    eprintln!("peer tcp accept error: {e}");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
            };
            let Ok(permit) = conn_cap.clone().try_acquire_owned() else {
                drop(s);
                continue;
            };
            let _ = s.set_nodelay(true);
            let router = router.clone();
            if let Some(acc) = acceptor.clone() {
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Ok(Ok(tls_stream)) = tokio::time::timeout(STALL, acc.accept(s)).await {
                        let Some(certs) = tls_stream.get_ref().1.peer_certificates().map(|c| c.to_vec())
                        else {
                            return;
                        };
                        inbound_routed_checked(tls_stream, router, Some(&certs), PEER_IDLE_READ_TIMEOUT)
                            .await;
                    }
                });
            } else {
                tokio::spawn(async move {
                    let _permit = permit;
                    inbound_routed(s, router).await;
                });
            }
        }
    });
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `events`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound(listener: turmoil::net::TcpListener, events: Sender<Ev>) {
    spawn_turmoil_inbound_routed(listener, InboundRouter::Single(events));
}

/// Accepts incoming `turmoil` peer connections and feeds decoded frames into `router`.
#[cfg(all(test, not(feature = "shuttle")))]
pub fn spawn_turmoil_inbound_routed(listener: turmoil::net::TcpListener, router: InboundRouter) {
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((s, _)) => {
                    tokio::spawn(inbound_routed(s, router.clone()));
                }
                Err(_) => tokio::task::yield_now().await,
            }
        }
    });
}
