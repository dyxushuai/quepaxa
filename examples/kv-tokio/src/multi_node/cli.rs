//! Multi-group CLI bootstrap, shared physical RTT prober, and periodic window rebalancing.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use quepaxa::{Config, NodeId};
use quepaxa_multi::GroupId;
use tokio::net::TcpListener;
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::{MultiNodeConfig, MultiNodeHandle, start_multi_node};
use crate::cli_args::{ShutdownToken, serve_line_listeners};
use crate::client::{Cmd, Reply};
use crate::ops::{Compare, Request};
use crate::peer_io;
use crate::sync::Arc;

struct MultiClientReq {
    cmd: Cmd,
    reply: oneshot::Sender<Reply>,
}

impl From<(Cmd, oneshot::Sender<Reply>)> for MultiClientReq {
    fn from((cmd, reply): (Cmd, oneshot::Sender<Reply>)) -> Self {
        Self { cmd, reply }
    }
}

/// CLI arguments forwarded from `main.rs` for multi-shard / multi-group startup.
pub struct MultiCliArgs {
    pub cfg: Config,
    pub data_dir: PathBuf,
    pub bootstrap: bool,
    pub shards: usize,
    pub groups: u64,
    pub prefer_io_uring: bool,
    pub listen: SocketAddr,
    pub client_addr: SocketAddr,
    pub admin_listen: Option<SocketAddr>,
    pub admin_token: Option<String>,
    pub all_addrs: Vec<(u32, SocketAddr)>,
    pub transport: peer_io::TransportKind,
    pub tls_mode: peer_io::tls::TlsMode,
}

/// Spawns a periodic physical peer RTT prober (when `probe_tcp`) and shard `in_flight_slots` budget rebalancer.
pub fn spawn_rtt_and_window_task(
    handle: Arc<MultiNodeHandle>,
    me: u32,
    addrs: Vec<(u32, SocketAddr)>,
    interval: Duration,
    probe_tcp: bool,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        loop {
            tick.tick().await;
            if probe_tcp {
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
            }
            handle.rebalance_windows();
        }
    })
}

fn route_txn(
    handle: &MultiNodeHandle,
    compares: &[Compare],
    success: &[Request],
    failure: &[Request],
) -> Result<GroupId, &'static str> {
    let mut target: Option<GroupId> = None;
    let mut check_key = |key: &[u8]| -> Result<GroupId, &'static str> {
        let gid = handle.route_key(key)?;
        if let Some(prev) = target
            && prev != gid
        {
            return Err("ERR cross-group txn not supported");
        }
        target = Some(gid);
        Ok(gid)
    };
    for c in compares {
        check_key(&c.key)?;
    }
    for req in success.iter().chain(failure) {
        match req {
            Request::Put { key, .. } => {
                check_key(key)?;
            }
            Request::Delete { key, end, .. } => {
                let gid = check_key(key)?;
                if !end.is_empty() && !handle.group_contains_range(gid, key, end) {
                    return Err("ERR cross-group txn not supported");
                }
            }
            Request::Range(r) => {
                let gid = check_key(&r.key)?;
                if !r.end.is_empty() && !handle.group_contains_range(gid, &r.key, &r.end) {
                    return Err("ERR cross-group txn not supported");
                }
            }
            Request::Txn { .. }
            | Request::Split { .. }
            | Request::MergeFreeze { .. }
            | Request::MergeUnfreeze { .. }
            | Request::AbsorbChunk { .. } => {
                return Err("ERR cross-group txn not supported");
            }
        }
    }
    Ok(target.unwrap_or_else(|| handle.active_groups().into_iter().next().unwrap_or(GroupId(1))))
}

pub(super) fn route_client_cmd(handle: &MultiNodeHandle, cmd: &Cmd) -> Result<GroupId, &'static str> {
    Ok(match cmd {
        Cmd::Scoped { group, .. } => GroupId(*group),
        Cmd::Write(req) => match req {
            Request::Put { key, .. } | Request::Delete { key, .. } => handle.route_key(key)?,
            Request::Txn { compares, success, failure } => {
                return route_txn(handle, compares, success, failure);
            }
            Request::Range(r) => handle.route_key(&r.key)?,
            Request::Split { .. }
            | Request::MergeFreeze { .. }
            | Request::MergeUnfreeze { .. }
            | Request::AbsorbChunk { .. } => handle.active_groups().into_iter().next().unwrap_or(GroupId(1)),
        },
        Cmd::Read { range, .. } => handle.route_key(&range.key)?,
        Cmd::Stats | Cmd::Reconfigure(..) | Cmd::LeaderOrder(_) => {
            handle.active_groups().into_iter().next().unwrap_or(GroupId(1))
        }
        Cmd::Split { parent, .. } => GroupId(*parent),
        Cmd::Merge { source, .. } => GroupId(*source),
    })
}

/// Runs the `kv-tokio` CLI in multi-shard / multi-group mode (`--shards` / `--groups`).
pub async fn run_cli(cli: MultiCliArgs) {
    let me = cli.cfg.id.0;
    let mut node_cfg = MultiNodeConfig::new(cli.shards, cli.groups.max(1), cli.data_dir, cli.cfg);
    node_cfg.bootstrap = cli.bootstrap;
    node_cfg.wal.prefer_io_uring = cli.prefer_io_uring;

    let all_addrs = cli.all_addrs;
    let configured_peers: Vec<u32> =
        all_addrs.iter().filter(|&&(id, _)| id != me).map(|&(id, _)| id).collect();
    let (peers, tcp_listener, quic_endpoint) = match cli.transport {
        peer_io::TransportKind::Tcp => {
            let tls = peer_io::tls::build_tls_config_for_node(&cli.tls_mode, me).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let (peers, _) = peer_io::tcp_peers(me, all_addrs.clone(), tls.as_ref());
            let listener = TcpListener::bind(cli.listen).await.unwrap_or_else(|e| {
                eprintln!("kv-tokio: bind peer {}: {e}", cli.listen);
                std::process::exit(1);
            });
            (Arc::new(peers), Some((listener, tls)), None)
        }
        peer_io::TransportKind::Quic => {
            let tls = peer_io::tls::quic_tls_config(&cli.tls_mode, me).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let (endpoint, client_cfg) = peer_io::quic::bind_endpoint(cli.listen, &tls).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let peers = peer_io::quic::quic_peers(me, &endpoint, &client_cfg, &tls, all_addrs.clone());
            (Arc::new(peers), None, Some(endpoint))
        }
    };

    let handle = Arc::new(start_multi_node(node_cfg, peers).unwrap_or_else(|e| {
        eprintln!("kv-tokio: {e}");
        std::process::exit(2);
    }));
    let router = handle.router();
    if let Some((listener, tls)) = tcp_listener {
        peer_io::tcp::spawn_tcp_inbound_sink(listener, router, tls.as_ref(), configured_peers);
    } else if let Some(endpoint) = quic_endpoint {
        peer_io::quic::spawn_quic_inbound_sink(endpoint, router);
    }
    let probe_tcp = cli.transport == peer_io::TransportKind::Tcp
        && matches!(cli.tls_mode, peer_io::tls::TlsMode::Disabled);
    let rtt_task =
        spawn_rtt_and_window_task(handle.clone(), me, all_addrs, Duration::from_secs(1), probe_tcp);

    let client_listener = TcpListener::bind(cli.client_addr).await.unwrap_or_else(|e| {
        eprintln!("kv-tokio: bind client {}: {e}", cli.client_addr);
        std::process::exit(1);
    });
    let admin_listener = match cli.admin_listen {
        Some(addr) => Some(TcpListener::bind(addr).await.unwrap_or_else(|e| {
            eprintln!("kv-tokio: bind admin {addr}: {e}");
            std::process::exit(1);
        })),
        None => None,
    };
    let uring_compiled = cfg!(all(target_os = "linux", feature = "io-uring"));
    eprintln!(
        "kv-tokio {me} (multi): shards={}, groups={}, wal={} (io-uring compiled={}, prefer={}), peers on {}, clients on {}",
        handle.num_shards(),
        cli.groups.max(1),
        handle.wal().metrics().backend,
        uring_compiled,
        cli.prefer_io_uring,
        cli.listen,
        cli.client_addr
    );
    const MAX_CONCURRENT_ADMIN_OPS: usize = 16;
    let (compat_tx, mut compat_rx) = tmpsc::channel::<MultiClientReq>(1024);
    let h2 = handle.clone();
    let admin_sem = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_ADMIN_OPS));
    tokio::spawn(async move {
        while let Some(MultiClientReq { cmd, reply }) = compat_rx.recv().await {
            let (scoped_group, inner_cmd) = match cmd {
                Cmd::Scoped { group, inner } => (Some(GroupId(group)), *inner),
                other => (None, other),
            };
            match inner_cmd {
                Cmd::Split { parent, child, key, members } => {
                    let Ok(permit) = admin_sem.clone().try_acquire_owned() else {
                        let _ = reply.send(Reply::Text("ERR busy".to_owned()));
                        continue;
                    };
                    let h_req = h2.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let res = h_req
                            .split_group(GroupId(parent), GroupId(child), key, members)
                            .await
                            .map_err(|_| quepaxa_multi::MultiError::Fenced)
                            .and_then(|r| r);
                        let msg = match res {
                            Ok(()) => "OK".to_owned(),
                            Err(e) => format!("ERR {e:?}"),
                        };
                        let _ = reply.send(Reply::Text(msg));
                    });
                }
                Cmd::Merge { source, target } => {
                    let Ok(permit) = admin_sem.clone().try_acquire_owned() else {
                        let _ = reply.send(Reply::Text("ERR busy".to_owned()));
                        continue;
                    };
                    let h_req = h2.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let res = h_req
                            .merge_group(GroupId(source), GroupId(target))
                            .await
                            .map_err(|_| quepaxa_multi::MultiError::Fenced)
                            .and_then(|r| r);
                        let msg = match res {
                            Ok(()) => "OK".to_owned(),
                            Err(e) => format!("ERR {e:?}"),
                        };
                        let _ = reply.send(Reply::Text(msg));
                    });
                }
                other => match scoped_group.map_or_else(|| route_client_cmd(&h2, &other), Ok) {
                    Ok(gid) => h2.dispatch_client(gid, other, reply),
                    Err(msg) => {
                        let text =
                            if msg.starts_with("ERR ") { msg.to_owned() } else { format!("ERR {msg}") };
                        let _ = reply.send(Reply::Text(text));
                    }
                },
            }
        }
    });
    serve_line_listeners(
        client_listener,
        admin_listener,
        compat_tx,
        cli.admin_token,
        ShutdownToken::os_only(),
    )
    .await;
    rtt_task.abort();
    handle.shutdown();
}
