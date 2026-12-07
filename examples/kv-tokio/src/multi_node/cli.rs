//! Multi-group CLI bootstrap, shared physical RTT prober, and periodic window rebalancing.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use quepaxa::{Config, NodeId};
use quepaxa_multi::GroupId;
use tokio::net::TcpListener;
use tokio::sync::mpsc as tmpsc;

use super::{MultiNodeConfig, MultiNodeHandle, start_multi_node};
use crate::client;
use crate::peer_io;
use crate::peer_io::router::InboundRouter;
use crate::sync::Arc;

/// Spawns a periodic physical peer RTT prober and shard `in_flight_slots` budget rebalancer.
pub fn spawn_rtt_and_window_task(
    handle: Arc<MultiNodeHandle>,
    me: u32,
    addrs: Vec<(u32, SocketAddr)>,
    interval: Duration,
) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        loop {
            tick.tick().await;
            for &(peer_id, addr) in &addrs {
                if peer_id == me {
                    continue;
                }
                let start = Instant::now();
                if tokio::time::timeout(Duration::from_millis(250), tokio::net::TcpStream::connect(addr))
                    .await
                    .is_ok_and(|r| r.is_ok())
                {
                    let rtt_ns = start.elapsed().as_nanos().max(1) as u64;
                    handle.inject_peer_rtt(NodeId(peer_id), rtt_ns);
                }
            }
            handle.rebalance_windows();
        }
    });
}

/// Runs the `kv-tokio` CLI in multi-shard / multi-group mode (`--shards` / `--groups`).
#[expect(clippy::too_many_arguments, reason = "explicit CLI arguments passed from main.rs")]
pub async fn run_cli(
    cfg: Config,
    data_dir: PathBuf,
    shards: usize,
    groups: u64,
    prefer_io_uring: bool,
    listen: SocketAddr,
    client_addr: SocketAddr,
    all_addrs: Vec<(u32, SocketAddr)>,
    transport: peer_io::TransportKind,
    tls_mode: peer_io::tls::TlsMode,
) {
    let me = cfg.id.0;
    let mut node_cfg = MultiNodeConfig::new(shards, groups.max(1), data_dir, cfg);
    node_cfg.wal.prefer_io_uring = prefer_io_uring;

    let (peers, tcp_listener, quic_endpoint) = match transport {
        peer_io::TransportKind::Tcp => {
            let tls = peer_io::tls::build_tls_config(&tls_mode).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let (peers, _) = peer_io::tcp_peers(me, all_addrs.clone(), tls.as_ref());
            let listener = TcpListener::bind(listen).await.expect("bind peer address");
            (Arc::new(peers), Some((listener, tls)), None)
        }
        peer_io::TransportKind::Quic => {
            let tls = peer_io::tls::quic_tls_config(&tls_mode).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let (endpoint, client_cfg) = peer_io::quic::bind_endpoint(listen, &tls).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let peers = peer_io::quic::quic_peers(me, &endpoint, &client_cfg, &tls, all_addrs.clone());
            (Arc::new(peers), None, Some(endpoint))
        }
    };

    let handle = Arc::new(start_multi_node(node_cfg, peers).expect("start multi-shard node"));
    let router = InboundRouter::Multi(handle.router());
    if let Some((listener, tls)) = tcp_listener {
        peer_io::tcp::spawn_tcp_inbound_routed(listener, router, tls.as_ref());
    } else if let Some(endpoint) = quic_endpoint {
        peer_io::quic::spawn_quic_inbound_routed(endpoint, router);
    }
    spawn_rtt_and_window_task(handle.clone(), me, all_addrs, Duration::from_secs(1));

    let client_listener = TcpListener::bind(client_addr).await.expect("bind client address");
    eprintln!(
        "kv-tokio {me} (multi): shards={}, groups={}, wal={}, peers on {listen}, clients on {client_addr}",
        handle.num_shards(),
        groups.max(1),
        handle.wal().metrics().backend,
    );
    let (compat_tx, mut compat_rx) = tmpsc::channel::<crate::node::Ev>(1024);
    let h2 = handle.clone();
    tokio::spawn(async move {
        while let Some(ev) = compat_rx.recv().await {
            if let crate::node::Ev::Client { cmd, reply } = ev {
                let rx = h2.submit_client(GroupId(1), cmd);
                tokio::spawn(async move {
                    if let Ok(r) = rx.await {
                        let _ = reply.send(r);
                    }
                });
            }
        }
    });
    while let Ok((s, _)) = client_listener.accept().await {
        let _ = s.set_nodelay(true);
        let (r, w) = s.into_split();
        tokio::spawn(client::serve_line(r, w, compat_tx.clone()));
    }
}
