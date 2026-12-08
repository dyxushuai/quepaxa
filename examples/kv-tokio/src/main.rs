//! A replicated key-value store over QuePaxa: the reference runtime for `quepaxa`.
//!
//! ```text
//! kv-tokio --id 0 --members 0=127.0.0.1:7100,1=127.0.0.1:7101,2=127.0.0.1:7102 \
//!          --client 127.0.0.1:7200 --data /tmp/kv0 --bootstrap [--snapshot-every 1000] \
//!          [--admin-listen 127.0.0.1:7300] [--admin-token SECRET] [--leader-order 2,0,1] \
//!          [--peers 3=127.0.0.1:7103] [--etcd 127.0.0.1:2379] [--retransmit-ms 400] [--hedge-max-ms 3000] \
//!          [--placement on] [--placement-periods 30000,120000] [--max-in-flight-slots 10] \
//!          [--hedge-min-ms 3000] [--inline-batch-bytes 1024] [--admission-bytes 16777216] [--follow-ms 50] \
//!          [--transport tcp|quic] [--tls-ca CA --tls-cert CERT --tls-key KEY]
//! ```
//!
//! Fresh genesis requires `--bootstrap` (and refuses non-empty data directories); restarts omit
//! `--bootstrap` and recover from durable storage. Admin commands (`RECONFIGURE`, `LEADERS`,
//! `SPLIT`, `MERGE`) are disabled on `--client` unless `--admin-token` is set (without
//! `--admin-listen`) or separated onto `--admin-listen`.

mod apply;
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

use cli_args::{config, parse_args, serve_line_listeners, tls_mode};
use node::Node;
use storage::Disk;

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("redline") {
        redline::run_cli().await;
        return;
    }
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("kv-tokio: {e}");
            std::process::exit(2);
        }
    };
    let mut cfg = config(&args);
    let admit = args.admission_bytes.unwrap_or_else(|| node::admission_bytes(&cfg));
    let min_cache =
        u64::from(cfg.max_batch_bytes).saturating_mul(u64::from(cfg.max_in_flight_slots).saturating_mul(2));
    cfg.content_cache_bytes = Some(admit.saturating_mul(2).max(min_cache).min(u64::from(u32::MAX)) as u32);
    let cluster_id = cfg.cluster_id;
    let all_addrs: Vec<(u32, SocketAddr)> = args.members.iter().chain(&args.peers).copied().collect();
    let listen = all_addrs
        .iter()
        .find_map(|&(id, addr)| (id == args.id).then_some(addr))
        .expect("--members or --peers must include --id");
    let tls_mode = tls_mode(&args);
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

    let (disk, records) = Disk::open(&args.data).expect("open data directory");
    let has_snapshot = disk.load_snapshot().expect("probe snapshot").is_some();
    let has_durable = !records.is_empty() || has_snapshot;
    if args.bootstrap && has_durable {
        eprintln!("kv-tokio: refusing --bootstrap on non-empty data directory");
        std::process::exit(2);
    }
    if !args.bootstrap && !has_durable {
        eprintln!("kv-tokio: empty data directory; pass --bootstrap to initialize a new cluster");
        std::process::exit(2);
    }
    let replica = if args.bootstrap {
        Replica::bootstrap(cfg, Timestamp(0)).expect("bootstrap replica")
    } else {
        Replica::new(cfg, records, Timestamp(0)).expect("recover replica")
    };

    let (events, rx) = tmpsc::channel(65_536);
    let peers = match args.transport {
        peer_io::TransportKind::Tcp => {
            let tls = peer_io::tls::build_tls_config_for_node(&tls_mode, args.id).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let (peers, _) = peer_io::tcp_peers(args.id, all_addrs, tls.as_ref());
            let peer_listener = TcpListener::bind(listen).await.expect("bind peer address");
            peer_io::spawn_tcp_inbound(peer_listener, events.clone(), tls.as_ref());
            peers
        }
        peer_io::TransportKind::Quic => {
            let tls = peer_io::tls::quic_tls_config(&tls_mode, args.id).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let (endpoint, client_cfg) = peer_io::quic::bind_endpoint(listen, &tls).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let peers = peer_io::quic::quic_peers(args.id, &endpoint, &client_cfg, &tls, all_addrs);
            peer_io::quic::spawn_quic_inbound(endpoint, events.clone());
            peers
        }
    };
    let mut node = Node::new(replica, disk, peers, args.snapshot_every, events.clone());
    node.admit_up_to(admit);
    if let Err(e) = node.restore() {
        eprintln!("kv-tokio: {e}");
        std::process::exit(1);
    }
    let node_thread = sync::thread::spawn(move || node.run(rx));

    let client_listener = TcpListener::bind(args.client).await.expect("bind client address");
    let admin_listener = match args.admin_listen {
        Some(addr) => Some(TcpListener::bind(addr).await.expect("bind admin address")),
        None => None,
    };
    eprintln!("kv-tokio {}: peers on {listen} ({:?}), clients on {}", args.id, args.transport, args.client);
    let shutdown_events = events.clone();
    if let Some(addr) = args.etcd {
        let service = grpc::KvServer::new(grpc::EtcdKv::new(events.clone(), cluster_id, args.id));
        eprintln!("kv-tokio {}: etcd v3 KV API on {addr}", args.id);
        tokio::spawn(async move {
            if let Err(e) = tonic::transport::Server::builder()
                .tcp_nodelay(true)
                .initial_connection_window_size(Some(64 * 1024 * 1024))
                .initial_stream_window_size(Some(8 * 1024 * 1024))
                .add_service(service)
                .serve_with_shutdown(addr, cli_args::shutdown_signal())
                .await
            {
                eprintln!("kv-tokio: etcd API on {addr}: {e}");
                std::process::exit(1);
            }
        });
    }
    serve_line_listeners(client_listener, admin_listener, events, args.admin_token).await;
    let _ = shutdown_events.send(node::Ev::Shutdown).await;
    let _ = node_thread.join();
}
