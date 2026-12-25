//! A replicated key-value store over QuePaxa: the reference runtime for `quepaxa`.
//!
//! ```text
//! kv-tokio --id 0 --members 0=127.0.0.1:7100,1=127.0.0.1:7101,2=127.0.0.1:7102 \
//!          --client 127.0.0.1:7200 --data /tmp/kv0 --bootstrap [--snapshot-every 10000] \
//!          [--admin-listen 127.0.0.1:7300] [--admin-token SECRET] [--leader-order 2,0,1] \
//!          [--peers 3=127.0.0.1:7103] [--etcd 127.0.0.1:2379] [--retransmit-ms 400] [--hedge-max-ms 3000] \
//!          [--placement on] [--placement-periods 30000,120000] [--max-in-flight-slots 10] \
//!          [--tune-in-flight-slots on] [--hedge-min-ms 3000] [--inline-batch-bytes 1024] \
//!          [--admission-bytes 16777216] [--follow-ms 50] [--transport tcp|quic] \
//!          [--tls-ca CA --tls-cert CERT --tls-key KEY] [--tls-self-signed (feature insecure-dev-tls)] \
//!          [--shards 1] [--groups 1] [--io-uring on|off]
//! kv-tokio redline --help
//! ```
//!
//! Fresh genesis requires `--bootstrap` (and refuses non-empty data directories); restarts omit
//! `--bootstrap` and recover from durable storage. Admin commands (`RECONFIGURE`, `LEADERS`,
//! `SPLIT`, `MERGE`) are disabled on `--client` unless `--admin-token` is set (without
//! `--admin-listen`) or separated onto `--admin-listen`.

mod apply;
mod bell;
mod cli_args;
mod client;
mod grpc;
mod kv;
mod multi_apply;
mod multi_node;
#[cfg(all(test, not(feature = "shuttle")))]
mod multi_turmoil_tests;
mod node;
mod ops;
#[cfg(all(test, not(feature = "shuttle")))]
mod p1_hardening_tests;
mod pb;
mod peer_io;
mod persist;
mod redline;
mod storage;
mod sync;
#[cfg(all(test, not(feature = "shuttle")))]
mod turmoil_tests;
mod wal;

use std::net::SocketAddr;

use quepaxa::{Replica, Timestamp};
use tokio::net::TcpListener;
use tokio::sync::mpsc as tmpsc;

/// The event loop and the snapshot thread allocate and free heavily at once; with the system
/// allocator, cross-thread frees made compaction take 2-8 ms instead of under 2 ms.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use cli_args::{ParseOutcome, config, parse_args, serve_line_listeners, shutdown_channel, tls_mode, usage};
use node::{Node, PeerSink};
use storage::Disk;

fn exit_err(code: i32, e: impl std::fmt::Display) -> ! {
    eprintln!("kv-tokio: {e}");
    std::process::exit(code);
}

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("redline") {
        redline::run_cli().await;
        return;
    }
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(ParseOutcome::Args(a)) => *a,
        Ok(ParseOutcome::Help) => {
            println!("{}", usage());
            return;
        }
        Err(e) => exit_err(2, e),
    };
    let cfg = config(&args);
    let max_batch_bytes = cfg.max_batch_bytes;
    let mut cfg = cfg;
    let admit = args.admission_bytes.unwrap_or_else(|| node::admission_bytes(&cfg));
    let min_cache =
        u64::from(cfg.max_batch_bytes).saturating_mul(u64::from(cfg.max_in_flight_slots).saturating_mul(2));
    cfg.content_cache_bytes = Some(admit.saturating_mul(2).max(min_cache).min(u64::from(u32::MAX)) as u32);
    let cluster_id = cfg.cluster_id;
    let all_addrs: Vec<(u32, SocketAddr)> = args.members.iter().chain(&args.peers).copied().collect();
    let listen = all_addrs
        .iter()
        .find_map(|&(id, addr)| (id == args.id).then_some(addr))
        .unwrap_or_else(|| exit_err(2, "--members or --peers must include --id"));
    let tls_mode = tls_mode(&args);
    if args.allow_unauthenticated_admin
        && args.admin_token.is_none()
        && args.admin_listen.is_some_and(|a| !a.ip().is_loopback())
    {
        eprintln!(
            "kv-tokio {}: WARNING: --allow-unauthenticated-admin enabled for non-loopback --admin-listen without --admin-token",
            args.id
        );
    }
    if args.groups.is_some() || args.shards > 1 {
        multi_node::run_cli(multi_node::cli::MultiCliArgs {
            cfg,
            data_dir: args.data,
            bootstrap: args.bootstrap,
            shards: args.shards,
            groups: args.groups.unwrap_or(1),
            prefer_io_uring: args.io_uring,
            listen,
            client_addr: args.client,
            admin_listen: args.admin_listen,
            admin_token: args.admin_token,
            all_addrs,
            transport: args.transport,
            tls_mode,
        })
        .await;
        return;
    }

    let (disk, records) =
        Disk::open(&args.data).unwrap_or_else(|e| exit_err(1, format!("open data directory: {e}")));
    let has_snapshot =
        disk.load_snapshot().unwrap_or_else(|e| exit_err(1, format!("probe snapshot: {e}"))).is_some();
    let has_durable = !records.is_empty() || has_snapshot;
    if args.bootstrap && has_durable {
        exit_err(2, "refusing --bootstrap on non-empty data directory");
    }
    if !args.bootstrap && !has_durable {
        exit_err(2, "empty data directory; pass --bootstrap to initialize a new cluster");
    }
    let replica = if args.bootstrap {
        Replica::bootstrap(cfg, Timestamp(0))
            .unwrap_or_else(|e| exit_err(2, format!("bootstrap replica: {e}")))
    } else {
        Replica::new(cfg, records, Timestamp(0))
            .unwrap_or_else(|e| exit_err(2, format!("recover replica: {e}")))
    };

    let (events, rx) = tmpsc::channel(65_536);
    let configured_peers: Vec<u32> =
        all_addrs.iter().filter(|&&(id, _)| id != args.id).map(|&(id, _)| id).collect();
    let peers = match args.transport {
        peer_io::TransportKind::Tcp => {
            let tls = peer_io::tls::build_tls_config_for_node(&tls_mode, args.id)
                .unwrap_or_else(|e| exit_err(2, e));
            let (peers, _) = peer_io::tcp_peers(args.id, all_addrs, tls.as_ref());
            let peer_listener = TcpListener::bind(listen)
                .await
                .unwrap_or_else(|e| exit_err(1, format!("bind peer {listen}: {e}")));
            peer_io::spawn_tcp_inbound_sink(
                peer_listener,
                PeerSink(events.clone()),
                tls.as_ref(),
                configured_peers,
            );
            peers
        }
        peer_io::TransportKind::Quic => {
            let tls = peer_io::tls::quic_tls_config(&tls_mode, args.id).unwrap_or_else(|e| exit_err(2, e));
            let (endpoint, client_cfg) =
                peer_io::quic::bind_endpoint(listen, &tls).unwrap_or_else(|e| exit_err(1, e));
            let peers = peer_io::quic::quic_peers(args.id, &endpoint, &client_cfg, &tls, all_addrs);
            peer_io::quic::spawn_quic_inbound_sink_with_peers(
                endpoint,
                PeerSink(events.clone()),
                configured_peers,
            );
            peers
        }
    };
    let mut node = Node::new(replica, disk, peers, args.snapshot_every, events.clone());
    node.admit_up_to(admit);
    if let Err(e) = node.restore() {
        exit_err(1, e);
    }
    let (shutdown_tx, shutdown_rx) = shutdown_channel();
    let node_thread = sync::thread::spawn(move || {
        node.run(rx);
        shutdown_tx.trigger();
    });

    let client_listener = TcpListener::bind(args.client)
        .await
        .unwrap_or_else(|e| exit_err(1, format!("bind client {}: {e}", args.client)));
    let admin_listener = match args.admin_listen {
        Some(addr) => Some(
            TcpListener::bind(addr).await.unwrap_or_else(|e| exit_err(1, format!("bind admin {addr}: {e}"))),
        ),
        None => None,
    };
    eprintln!("kv-tokio {}: peers on {listen} ({:?}), clients on {}", args.id, args.transport, args.client);
    let shutdown_events = events.clone();
    if let Some(addr) = args.etcd {
        let service = grpc::KvServer::new(grpc::EtcdKv::new(events.clone(), cluster_id, args.id))
            .max_decoding_message_size(grpc_max_decoding_message_size(max_batch_bytes));
        let mut grpc_shutdown = shutdown_rx.clone();
        eprintln!("kv-tokio {}: etcd v3 KV API on {addr}", args.id);
        tokio::spawn(async move {
            if let Err(e) = grpc_server_builder()
                .add_service(service)
                .serve_with_shutdown(addr, async move { grpc_shutdown.wait().await })
                .await
            {
                eprintln!("kv-tokio: etcd API on {addr}: {e}");
                std::process::exit(1);
            }
        });
    }
    serve_line_listeners(client_listener, admin_listener, events, args.admin_token, shutdown_rx).await;
    let _ = shutdown_events.send(node::Ev::Shutdown).await;
    let _ = node_thread.join();
}

pub(crate) fn grpc_max_decoding_message_size(max_batch_bytes: u32) -> usize {
    (max_batch_bytes as usize).saturating_add(256 * 1024).clamp(1 << 20, 16 << 20)
}

pub(crate) fn grpc_server_builder() -> tonic::transport::Server {
    tonic::transport::Server::builder()
        .tcp_nodelay(true)
        .initial_connection_window_size(Some(64 * 1024 * 1024))
        .initial_stream_window_size(Some(8 * 1024 * 1024))
        .concurrency_limit_per_connection(256)
        .timeout(std::time::Duration::from_secs(30))
        .max_concurrent_streams(Some(256))
        .http2_keepalive_interval(Some(std::time::Duration::from_secs(30)))
        .http2_keepalive_timeout(Some(std::time::Duration::from_secs(10)))
}
