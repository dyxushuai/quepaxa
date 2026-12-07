//! A replicated key-value store over QuePaxa: the reference runtime for `quepaxa`.
//!
//! ```text
//! kv-tokio --id 0 --members 0=127.0.0.1:7100,1=127.0.0.1:7101,2=127.0.0.1:7102 \
//!          --client 127.0.0.1:7200 --data /tmp/kv0 [--snapshot-every 1000] [--leader-order 2,0,1] \
//!          [--peers 3=127.0.0.1:7103] [--etcd 127.0.0.1:2379] [--retransmit-ms 400] [--hedge-max-ms 3000]
//!          [--placement on] [--placement-periods 30000,120000] [--max-in-flight-slots 10]
//!          [--hedge-min-ms 3000] [--inline-batch-bytes 1024] [--admission-bytes 16777216] [--follow-ms 50]
//!          [--transport tcp|quic] [--tls-self-signed | --tls-ca CA --tls-cert CERT --tls-key KEY]
//! ```
//!
//! `--retransmit-ms`, `--hedge-min-ms` and `--hedge-max-ms` set the replica's
//! `retransmit_interval`, `hedge_min` and `hedge_max`; raise the first and last above the
//! longest round trip and commit path on a WAN. `--follow-ms` sets `follow_interval` for
//! non-voting observers and pre-join replicas (defaults to `retransmit_interval` when `--id`
//! is not in `--members`; `0` disables background polling).
//! `--placement on` lets the leader move to the replica where writes commit fastest (set it
//! on every replica); `--placement-periods` sets its sustained period and hold in ms.
//! `--max-in-flight-slots` sets how many slots the replica drives at once (the pipeline).
//! `STATS` ends with `EGRESS <id>=<bytes>,..` (bytes queued to each peer link, framing
//! included) and `LEADERS <ids>`, the leader order in force.
//!
//! `--members` are the configured members; `--peers` are replicas that may join later (a
//! joining replica runs with the same `--members` and finds its own address in `--peers`).
//!
//! Clients speak lines: `PUT <key> <value>` → `OK`, `GET <key>` (linearizable, through a
//! read barrier) → `VALUE <v>` | `NONE`, `STALE <key>` (local, possibly stale), `STATS` →
//! `STATS <counters>`, `RECONFIGURE <ids> [LEADERS <ids>]` (comma-separated) → `OK` once
//! the change is decided, and `LEADERS <ids>` (every member in force, preferred leader first)
//! → `OK` once the new leader order is decided. Requests on one connection may be pipelined; replies come back in
//! order.
//!
//! With `--etcd`, the same replica also serves etcd v3's KV gRPC API (`Range`, `Put`,
//! `DeleteRange`, single-level `Txn`), so etcd's clients and tools work against it; see
//! `src/grpc.rs` for what is refused.
//!
//! A replica removed by a change keeps serving until the new members no longer need it,
//! then exits with status 0 (`Action::Retired`); its data directory may then be deleted.
//! `RECONFIGURE` only names replicas with a known address.
//!
//! Peer transport defaults to plaintext TCP (`--transport tcp`), or QUIC over TLS 1.3
//! (`--transport quic`). Pass `--tls-ca`, `--tls-cert`, and `--tls-key` for mTLS (or
//! `--tls-self-signed` for deterministic dev-CA mTLS across local processes).

mod apply;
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
use std::path::PathBuf;

use quepaxa::{Config, NodeId, Replica, Timestamp};
use tokio::net::TcpListener;
use tokio::sync::mpsc as tmpsc;

/// The event loop and the snapshot thread allocate and free heavily at once; with the system
/// allocator, cross-thread frees made compaction take 2-8 ms instead of under 2 ms.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use node::Node;
use storage::Disk;

struct Args {
    id: u32,
    members: Vec<(u32, SocketAddr)>,
    /// Replicas that may join later.
    peers: Vec<(u32, SocketAddr)>,
    client: SocketAddr,
    /// Where to serve etcd's v3 KV gRPC API, if anywhere.
    etcd: Option<SocketAddr>,
    data: PathBuf,
    snapshot_every: u64,
    leader_order: Vec<NodeId>,
    retransmit_ms: Option<u64>,
    hedge_min_ms: Option<u64>,
    hedge_max_ms: Option<u64>,
    placement: bool,
    placement_periods: Option<(u64, u64)>,
    max_in_flight_slots: Option<u32>,
    tune_in_flight_slots: bool,
    inline_batch_bytes: Option<u32>,
    admission_bytes: Option<u64>,
    follow_ms: Option<u64>,
    transport: peer_io::TransportKind,
    tls_ca: Option<PathBuf>,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    tls_self_signed: bool,
    shards: usize,
    groups: Option<u64>,
    io_uring: bool,
}

const MILLI: u64 = 1_000_000;

fn parse_args(mut it: impl Iterator<Item = String>) -> Result<Args, String> {
    let (mut id, mut members, mut client, mut data, mut every) = (None, Vec::new(), None, None, 10_000);
    let (mut leader_order, mut peers, mut etcd) = (Vec::new(), Vec::new(), None);
    let (mut retransmit_ms, mut hedge_max_ms, mut placement) = (None, None, false);
    let (mut placement_periods, mut max_in_flight_slots, mut hedge_min_ms) = (None, None, None);
    let (mut inline_batch_bytes, mut admission_bytes, mut tune_in_flight_slots, mut follow_ms) =
        (None, None, false, None);
    let mut transport = peer_io::TransportKind::Tcp;
    let (mut tls_ca, mut tls_cert, mut tls_key, mut tls_self_signed) = (None, None, None, false);
    let (mut shards, mut groups, mut io_uring) = (1usize, None, true);
    let addrs = |flag: &str, value: &str| -> Result<Vec<(u32, SocketAddr)>, String> {
        value
            .split(',')
            .map(|m| {
                let (i, a) = m.split_once('=').ok_or(format!("{flag}: expected id=addr"))?;
                Ok((
                    i.parse().map_err(|e| format!("{flag}: {e}"))?,
                    a.parse().map_err(|e| format!("{flag}: {e}"))?,
                ))
            })
            .collect()
    };
    while let Some(flag) = it.next() {
        if flag == "--tls-self-signed" {
            tls_self_signed = true;
            continue;
        }
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--id" => id = Some(value.parse().map_err(|e| format!("--id: {e}"))?),
            "--members" => members = addrs("--members", &value)?,
            "--peers" => peers = addrs("--peers", &value)?,
            "--client" => client = Some(value.parse().map_err(|e| format!("--client: {e}"))?),
            "--data" => data = Some(PathBuf::from(value)),
            "--etcd" => etcd = Some(value.parse().map_err(|e| format!("--etcd: {e}"))?),
            "--snapshot-every" => every = value.parse().map_err(|e| format!("--snapshot-every: {e}"))?,
            "--leader-order" => {
                for i in value.split(',') {
                    leader_order.push(NodeId(i.parse().map_err(|e| format!("--leader-order: {e}"))?));
                }
            }
            "--retransmit-ms" => {
                retransmit_ms = Some(value.parse().map_err(|e| format!("--retransmit-ms: {e}"))?)
            }
            "--hedge-min-ms" => {
                hedge_min_ms = Some(value.parse().map_err(|e| format!("--hedge-min-ms: {e}"))?)
            }
            "--hedge-max-ms" => {
                hedge_max_ms = Some(value.parse().map_err(|e| format!("--hedge-max-ms: {e}"))?)
            }
            "--placement" => {
                placement = match value.as_str() {
                    "on" => true,
                    "off" => false,
                    _ => return Err("--placement: expected on or off".to_owned()),
                }
            }
            "--placement-periods" => {
                let ms = |v: &str| v.parse::<u64>().map_err(|e| format!("--placement-periods: {e}"));
                let (sustain, hold) =
                    value.split_once(',').ok_or("--placement-periods: expected SUSTAIN_MS,HOLD_MS")?;
                placement_periods = Some((ms(sustain)?, ms(hold)?));
            }
            "--max-in-flight-slots" => {
                max_in_flight_slots = Some(value.parse().map_err(|e| format!("--max-in-flight-slots: {e}"))?)
            }
            "--tune-in-flight-slots" => {
                tune_in_flight_slots = match value.as_str() {
                    "on" => true,
                    "off" => false,
                    _ => return Err("--tune-in-flight-slots: expected on or off".to_owned()),
                }
            }
            "--inline-batch-bytes" => {
                inline_batch_bytes = Some(value.parse().map_err(|e| format!("--inline-batch-bytes: {e}"))?)
            }
            "--admission-bytes" => {
                admission_bytes = Some(value.parse().map_err(|e| format!("--admission-bytes: {e}"))?)
            }
            "--follow-ms" => follow_ms = Some(value.parse().map_err(|e| format!("--follow-ms: {e}"))?),
            "--transport" => {
                transport = match value.as_str() {
                    "tcp" => peer_io::TransportKind::Tcp,
                    "quic" => peer_io::TransportKind::Quic,
                    _ => return Err("--transport: expected tcp or quic".to_owned()),
                }
            }
            "--tls-ca" => tls_ca = Some(PathBuf::from(value)),
            "--tls-cert" => tls_cert = Some(PathBuf::from(value)),
            "--tls-key" => tls_key = Some(PathBuf::from(value)),
            "--shards" => shards = value.parse::<usize>().map_err(|e| format!("--shards: {e}"))?.max(1),
            "--groups" => groups = Some(value.parse().map_err(|e| format!("--groups: {e}"))?),
            "--io-uring" => {
                io_uring = match value.as_str() {
                    "on" => true,
                    "off" => false,
                    _ => return Err("--io-uring: expected on or off".to_owned()),
                }
            }
            other => return Err(format!("unknown flag {other}")),
        }
    }
    let tls_custom_any = tls_ca.is_some() || tls_cert.is_some() || tls_key.is_some();
    if tls_custom_any && (tls_ca.is_none() || tls_cert.is_none() || tls_key.is_none()) {
        return Err("--tls-ca, --tls-cert, and --tls-key must all be set together".to_owned());
    }
    if tls_self_signed && tls_custom_any {
        return Err("--tls-self-signed cannot be combined with --tls-ca/--tls-cert/--tls-key".to_owned());
    }
    let mut ids: Vec<u32> = members.iter().chain(&peers).map(|(i, _)| *i).collect();
    ids.sort_unstable();
    if let Some(w) = ids.windows(2).find(|w| w[0] == w[1]) {
        return Err(format!("replica {} is listed twice in --members/--peers", w[0]));
    }
    Ok(Args {
        id: id.ok_or("--id is required")?,
        client: client.ok_or("--client is required")?,
        etcd,
        data: data.ok_or("--data is required")?,
        members,
        peers,
        snapshot_every: every,
        leader_order,
        retransmit_ms,
        hedge_min_ms,
        hedge_max_ms,
        placement,
        placement_periods,
        max_in_flight_slots,
        tune_in_flight_slots,
        inline_batch_bytes,
        admission_bytes,
        follow_ms,
        transport,
        tls_ca,
        tls_cert,
        tls_key,
        tls_self_signed,
        shards,
        groups,
        io_uring,
    })
}

fn tls_mode(args: &Args) -> peer_io::tls::TlsMode {
    if args.tls_self_signed {
        peer_io::tls::TlsMode::SelfSigned
    } else if let (Some(ca), Some(cert), Some(key)) = (&args.tls_ca, &args.tls_cert, &args.tls_key) {
        peer_io::tls::TlsMode::Custom { ca: ca.clone(), cert: cert.clone(), key: key.clone() }
    } else {
        peer_io::tls::TlsMode::Disabled
    }
}

/// The replica's configuration: what the flags set, `Config::new`'s defaults otherwise.
fn config(args: &Args) -> Config {
    let members: Vec<NodeId> = args.members.iter().map(|(i, _)| NodeId(*i)).collect();
    let mut cluster_id = [0u8; 16];
    cluster_id[..8].copy_from_slice(b"kv-tokio");
    let mut cfg = Config::new(cluster_id, NodeId(args.id), members, seed());
    cfg.leader_order = args.leader_order.clone();
    // Room for seconds of a busy node's requests: with the default (4096), a CPU
    // stall of a few hundred milliseconds under 40k requests/s fails requests with `Busy`
    // instead of queueing them.
    cfg.max_outstanding_proposals = 1 << 16;
    if let Some(ms) = args.retransmit_ms {
        cfg.retransmit_interval = ms.saturating_mul(MILLI);
    }
    if let Some(ms) = args.hedge_min_ms {
        cfg.hedge_min = ms.saturating_mul(MILLI);
    }
    if let Some(ms) = args.hedge_max_ms {
        cfg.hedge_max = ms.saturating_mul(MILLI);
    }
    cfg.placement = args.placement;
    if let Some((sustain, hold)) = args.placement_periods {
        cfg.placement_sustain = sustain.saturating_mul(MILLI);
        cfg.placement_hold = hold.saturating_mul(MILLI);
    }
    if let Some(slots) = args.max_in_flight_slots {
        cfg.max_in_flight_slots = slots;
    }
    cfg.tune_in_flight_slots = args.tune_in_flight_slots;
    if let Some(bytes) = args.inline_batch_bytes {
        cfg.inline_batch_bytes = bytes;
    }
    cfg.follow_interval = match args.follow_ms {
        Some(ms) => ms.saturating_mul(MILLI),
        None if !cfg.members.contains(&cfg.id) => cfg.retransmit_interval,
        None => 0,
    };
    cfg
}

fn seed() -> [u8; 32] {
    let mut s = [0u8; 32];
    getrandom::fill(&mut s).expect("OS randomness");
    s
}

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
    // Keep every peer's per-origin unpinned content cache at least twice the per-replica
    // admission budget so newer `Data` batches from a busy origin never evict older ones
    // before the leader proposes or recorders pin them.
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
        multi_node::run_cli(
            cfg,
            args.data,
            args.shards,
            args.groups.unwrap_or(1),
            args.io_uring,
            listen,
            args.client,
            all_addrs,
            args.transport,
            tls_mode,
        )
        .await;
        return;
    }

    let (disk, records) = Disk::open(&args.data).expect("open data directory");
    let replica = Replica::new(cfg, records, Timestamp(0)).expect("recover replica");

    // Bounded: a busy replica thread holds peers and clients back; their tasks await room.
    let (events, rx) = tmpsc::channel(65_536);
    let peers = match args.transport {
        peer_io::TransportKind::Tcp => {
            let tls = peer_io::tls::build_tls_config(&tls_mode).unwrap_or_else(|e| {
                eprintln!("kv-tokio: {e}");
                std::process::exit(2);
            });
            let (peers, _) = peer_io::tcp_peers(args.id, all_addrs, tls.as_ref());
            let peer_listener = TcpListener::bind(listen).await.expect("bind peer address");
            peer_io::spawn_tcp_inbound(peer_listener, events.clone(), tls.as_ref());
            peers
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
    sync::thread::spawn(move || node.run(rx));

    let client_listener = TcpListener::bind(args.client).await.expect("bind client address");
    eprintln!("kv-tokio {}: peers on {listen} ({:?}), clients on {}", args.id, args.transport, args.client);
    if let Some(addr) = args.etcd {
        let service = grpc::KvServer::new(grpc::EtcdKv::new(events.clone(), cluster_id, args.id));
        eprintln!("kv-tokio {}: etcd v3 KV API on {addr}", args.id);
        tokio::spawn(async move {
            if let Err(e) = tonic::transport::Server::builder()
                .tcp_nodelay(true)
                .initial_connection_window_size(Some(64 * 1024 * 1024))
                .initial_stream_window_size(Some(8 * 1024 * 1024))
                .add_service(service)
                .serve(addr)
                .await
            {
                eprintln!("kv-tokio: etcd API on {addr}: {e}");
                std::process::exit(1);
            }
        });
    }
    while let Ok((s, _)) = client_listener.accept().await {
        let _ = s.set_nodelay(true);
        let (r, w) = s.into_split();
        tokio::spawn(client::serve_line(r, w, events.clone()));
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use super::*;

    fn args(line: &str) -> Result<Args, String> {
        parse_args(line.split_whitespace().map(str::to_owned))
    }

    #[test]
    fn a_replica_listed_twice_is_rejected() {
        let base = "--id 0 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2,1=127.0.0.1:3";
        assert!(args(base).is_ok());
        assert!(args(&format!("{base} --peers 2=127.0.0.1:4")).is_ok());
        let twice = args(&format!("{base} --peers 1=127.0.0.1:4")).err().unwrap();
        assert!(twice.contains("replica 1 is listed twice"), "{twice}");
        assert!(args("--id 0 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2,0=127.0.0.1:3").is_err());
    }

    #[test]
    fn wan_timers_reach_the_replica_config() {
        let base = "--id 0 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2";
        let wan = config(&args(&format!("{base} --retransmit-ms 400 --hedge-max-ms 3000")).unwrap());
        assert_eq!((wan.retransmit_interval, wan.hedge_max), (400 * MILLI, 3_000 * MILLI));
        let pinned = config(&args(&format!("{base},1=127.0.0.1:3 --leader-order 1,0")).unwrap());
        assert_eq!(pinned.leader_order, vec![NodeId(1), NodeId(0)], "the leader stays pinned");
        let plain = config(&args(base).unwrap());
        let default = Config::new([0; 16], NodeId(0), vec![NodeId(0)], [0; 32]);
        assert_eq!(
            (plain.retransmit_interval, plain.hedge_max),
            (default.retransmit_interval, default.hedge_max)
        );
        let zero = config(&args(&format!("{base} --hedge-max-ms 0")).unwrap());
        assert!(!wan.placement && config(&args(&format!("{base} --placement on")).unwrap()).placement);
        assert!(args(&format!("{base} --placement yes")).is_err());
        let periods = config(&args(&format!("{base} --placement-periods 30000,120000")).unwrap());
        assert_eq!((periods.placement_sustain, periods.placement_hold), (30_000 * MILLI, 120_000 * MILLI));
        assert!(args(&format!("{base} --placement-periods 30000")).is_err());
        assert_eq!(
            config(&args(&format!("{base} --max-in-flight-slots 10")).unwrap()).max_in_flight_slots,
            10
        );
        assert_eq!(plain.max_in_flight_slots, default.max_in_flight_slots);
        let pinned_delay = config(&args(&format!("{base} --hedge-min-ms 3000 --hedge-max-ms 3000")).unwrap());
        assert_eq!((pinned_delay.hedge_min, plain.hedge_min), (3_000 * MILLI, default.hedge_min));
        assert_eq!(wan.inline_batch_bytes, 1024);
        assert_eq!(
            config(&args(&format!("{base} --inline-batch-bytes 4096")).unwrap()).inline_batch_bytes,
            4096
        );
        assert!(args(&format!("{base} --inline-batch-bytes nope")).is_err());
        assert_eq!(plain.follow_interval, 0, "members do not poll by default");
        let obs = config(
            &args("--id 3 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2 --peers 3=127.0.0.1:3")
                .unwrap(),
        );
        assert_eq!(obs.follow_interval, obs.retransmit_interval, "non-members follow by default");
        assert_eq!(config(&args(&format!("{base} --follow-ms 25")).unwrap()).follow_interval, 25 * MILLI);
        assert_eq!(
            config(&args("--id 3 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2 --peers 3=127.0.0.1:3 --follow-ms 0").unwrap()).follow_interval,
            0
        );
        assert!(Replica::new(zero, [], Timestamp(0)).is_err(), "the replica's own validation refuses it");
        let bad = args(&format!("{base} --retransmit-ms soon")).err().unwrap();
        assert!(bad.starts_with("--retransmit-ms"), "{bad}");
        assert_eq!(args(base).unwrap().transport, peer_io::TransportKind::Tcp);
        assert_eq!(
            args(&format!("{base} --transport quic")).unwrap().transport,
            peer_io::TransportKind::Quic
        );
        assert!(args(&format!("{base} --transport sctp")).is_err());
        assert!(args(&format!("{base} --tls-self-signed")).unwrap().tls_self_signed);
        assert!(args(&format!("{base} --tls-ca ca.pem")).is_err());
        assert!(args(&format!("{base} --tls-self-signed --tls-ca a --tls-cert b --tls-key c")).is_err());
    }
}
