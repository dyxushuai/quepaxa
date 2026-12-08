//! CLI argument parsing, TLS mode resolution, and replica configuration builder.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use quepaxa::{Config, NodeId};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc as tmpsc};

use crate::client::{self, AuthPolicy};
use crate::node::Ev;
use crate::peer_io;

const MAX_CLIENT_CONNS: usize = 1024;

pub(crate) async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

pub(crate) async fn serve_line_listeners(
    client_listener: TcpListener,
    admin_listener: Option<TcpListener>,
    events: tmpsc::Sender<Ev>,
    admin_token: Option<String>,
) {
    let cap = Arc::new(Semaphore::new(MAX_CLIENT_CONNS));
    let client_policy = if admin_listener.is_some() {
        AuthPolicy::public_client(None)
    } else {
        AuthPolicy::public_client(admin_token.clone())
    };
    let admin_handle = admin_listener.map(|admin_listener| {
        let admin_events = events.clone();
        let admin_cap = cap.clone();
        let admin_policy = AuthPolicy::admin(admin_token);
        tokio::spawn(async move {
            while let Ok((s, _)) = admin_listener.accept().await {
                let Ok(permit) = admin_cap.clone().try_acquire_owned() else {
                    drop(s);
                    continue;
                };
                let _ = s.set_nodelay(true);
                let (r, w) = s.into_split();
                let ev = admin_events.clone();
                let pol = admin_policy.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    client::serve_line_with_policy(r, w, ev, pol).await;
                });
            }
        })
    });
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            res = client_listener.accept() => {
                let Ok((s, _)) = res else { break };
                let Ok(permit) = cap.clone().try_acquire_owned() else {
                    drop(s);
                    continue;
                };
                let _ = s.set_nodelay(true);
                let (r, w) = s.into_split();
                let ev = events.clone();
                let pol = client_policy.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    client::serve_line_with_policy(r, w, ev, pol).await;
                });
            }
        }
    }
    if let Some(h) = admin_handle {
        h.abort();
    }
}

pub(crate) const MILLI: u64 = 1_000_000;

pub(crate) struct Args {
    pub id: u32,
    pub members: Vec<(u32, SocketAddr)>,
    /// Replicas that may join later.
    pub peers: Vec<(u32, SocketAddr)>,
    pub client: SocketAddr,
    /// Optional separate admin listener for cluster control commands.
    pub admin_listen: Option<SocketAddr>,
    /// Optional shared bearer token required for admin commands.
    pub admin_token: Option<String>,
    /// Where to serve etcd's v3 KV gRPC API, if anywhere.
    pub etcd: Option<SocketAddr>,
    pub data: PathBuf,
    pub bootstrap: bool,
    pub snapshot_every: u64,
    pub leader_order: Vec<NodeId>,
    pub retransmit_ms: Option<u64>,
    pub hedge_min_ms: Option<u64>,
    pub hedge_max_ms: Option<u64>,
    pub placement: bool,
    pub placement_periods: Option<(u64, u64)>,
    pub max_in_flight_slots: Option<u32>,
    pub tune_in_flight_slots: bool,
    pub inline_batch_bytes: Option<u32>,
    pub admission_bytes: Option<u64>,
    pub follow_ms: Option<u64>,
    pub transport: peer_io::TransportKind,
    pub tls_ca: Option<PathBuf>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    #[cfg(feature = "insecure-dev-tls")]
    pub tls_self_signed: bool,
    pub shards: usize,
    pub groups: Option<u64>,
    pub io_uring: bool,
}

pub(crate) fn parse_args(mut it: impl Iterator<Item = String>) -> Result<Args, String> {
    let (mut id, mut members, mut client, mut data, mut every) = (None, Vec::new(), None, None, 10_000);
    let (mut admin_listen, mut admin_token) = (None, None);
    let (mut leader_order, mut peers, mut etcd) = (Vec::new(), Vec::new(), None);
    let (mut retransmit_ms, mut hedge_max_ms, mut placement) = (None, None, false);
    let (mut placement_periods, mut max_in_flight_slots, mut hedge_min_ms) = (None, None, None);
    let (mut inline_batch_bytes, mut admission_bytes, mut tune_in_flight_slots, mut follow_ms) =
        (None, None, false, None);
    let mut transport = peer_io::TransportKind::Tcp;
    let (mut tls_ca, mut tls_cert, mut tls_key) = (None, None, None);
    let mut tls_self_signed = false;
    let mut bootstrap = false;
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
        if flag == "--bootstrap" {
            bootstrap = true;
            continue;
        }
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--id" => id = Some(value.parse().map_err(|e| format!("--id: {e}"))?),
            "--members" => members = addrs("--members", &value)?,
            "--peers" => peers = addrs("--peers", &value)?,
            "--client" => client = Some(value.parse().map_err(|e| format!("--client: {e}"))?),
            "--admin-listen" => {
                admin_listen = Some(value.parse().map_err(|e| format!("--admin-listen: {e}"))?)
            }
            "--admin-token" => {
                if value.is_empty() {
                    return Err("--admin-token must be non-empty".to_owned());
                }
                admin_token = Some(value);
            }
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
    #[cfg(not(feature = "insecure-dev-tls"))]
    if tls_self_signed {
        return Err("--tls-self-signed requires the insecure-dev-tls feature".to_owned());
    }
    let mut ids: Vec<u32> = members.iter().chain(&peers).map(|(i, _)| *i).collect();
    ids.sort_unstable();
    if let Some(w) = ids.windows(2).find(|w| w[0] == w[1]) {
        return Err(format!("replica {} is listed twice in --members/--peers", w[0]));
    }
    Ok(Args {
        id: id.ok_or("--id is required")?,
        client: client.ok_or("--client is required")?,
        admin_listen,
        admin_token,
        etcd,
        data: data.ok_or("--data is required")?,
        bootstrap,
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
        #[cfg(feature = "insecure-dev-tls")]
        tls_self_signed,
        shards,
        groups,
        io_uring,
    })
}

pub(crate) fn tls_mode(args: &Args) -> peer_io::tls::TlsMode {
    #[cfg(feature = "insecure-dev-tls")]
    if args.tls_self_signed {
        return peer_io::tls::TlsMode::SelfSigned;
    }
    if let (Some(ca), Some(cert), Some(key)) = (&args.tls_ca, &args.tls_cert, &args.tls_key) {
        peer_io::tls::TlsMode::Custom { ca: ca.clone(), cert: cert.clone(), key: key.clone() }
    } else {
        peer_io::tls::TlsMode::Disabled
    }
}

/// The replica's configuration: what the flags set, `Config::new`'s defaults otherwise.
pub(crate) fn config(args: &Args) -> Config {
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

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use quepaxa::{Replica, Timestamp};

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
        assert!(Replica::bootstrap(zero, Timestamp(0)).is_err(), "the replica's own validation refuses it");
        let bad = args(&format!("{base} --retransmit-ms soon")).err().unwrap();
        assert!(bad.starts_with("--retransmit-ms"), "{bad}");
        assert_eq!(args(base).unwrap().transport, peer_io::TransportKind::Tcp);
        assert_eq!(
            args(&format!("{base} --transport quic")).unwrap().transport,
            peer_io::TransportKind::Quic
        );
        assert!(args(&format!("{base} --transport sctp")).is_err());
        assert!(args(&format!("{base} --tls-ca ca.pem")).is_err());
        assert!(args(&format!("{base} --tls-self-signed --tls-ca a --tls-cert b --tls-key c")).is_err());
        assert!(args(&format!("{base} --bootstrap")).unwrap().bootstrap);
        assert!(args(&format!("{base} --admin-listen 127.0.0.1:9000 --admin-token secret")).is_ok());
        let empty_token = [
            "--id",
            "0",
            "--client",
            "127.0.0.1:1",
            "--data",
            "d",
            "--members",
            "0=127.0.0.1:2",
            "--admin-token",
            "",
        ]
        .into_iter()
        .map(str::to_owned);
        assert!(parse_args(empty_token).is_err());
    }
}
