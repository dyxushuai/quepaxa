//! CLI argument parsing, TLS mode resolution, and replica configuration builder.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use quepaxa::{Config, NodeId, PlacementConfig};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc as tmpsc};

use crate::client::{self, AuthPolicy};
use crate::node::Ev;
use crate::peer_io;

const MAX_CLIENT_CONNS: usize = 1024;
const MAX_ADMIN_CONNS: usize = 64;

pub(crate) const USAGE: &str = "\
Usage: kv-tokio --id ID --members ID=ADDR,... --client ADDR --data DIR [--bootstrap] [OPTIONS]
       kv-tokio redline --help

Options:
  --peers ID=ADDR,...          Non-voting / future peer addresses
  --admin-listen ADDR          Separate listener for admin commands
  --admin-token SECRET         Admin bearer token (or QUEPAXA_ADMIN_TOKEN env)
  --etcd ADDR                  etcd v3 KV gRPC address (single-group mode only)
  --snapshot-every SLOTS       Snapshot interval in slots (default: 10000; 0 disables)
  --leader-order ID,...        Preferred leader order
  --retransmit-ms MS           Retransmit timer in ms
  --hedge-min-ms MS            Minimum read/write hedge delay in ms
  --hedge-max-ms MS            Maximum hedge delay in ms
  --placement on|off           Automatic WAN leader placement
  --placement-periods A,B      Placement sustain,hold periods in ms
  --max-in-flight-slots N      Pipeline window cap
  --tune-in-flight-slots on|off  Online pipeline window tuner
  --inline-batch-bytes BYTES   Inline batch threshold (default: 1024)
  --admission-bytes BYTES      In-flight write admission cap
  --follow-ms MS               Observer poll interval in ms
  --transport tcp|quic         Peer transport (default: tcp)
  --tls-ca PATH                CA certificate PEM for peer mTLS
  --tls-cert PATH              Leaf certificate PEM (SAN URI urn:quepaxa:node:<id>)
  --tls-key PATH               Leaf private key PEM
  --tls-self-signed            Dev-only shared CA (requires --features insecure-dev-tls)
  --shards N                   Multi-group shard worker count (default: 1)
  --groups N                   Initial consensus groups (enables multi-group mode)
  --io-uring on|off            Prefer Linux io_uring WAL (default: on)
  -h, --help                   Show this help";

async fn os_shutdown_signal() {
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

pub(crate) struct ShutdownSignal(tokio::sync::watch::Sender<bool>);

impl ShutdownSignal {
    pub(crate) fn trigger(&self) {
        let _ = self.0.send(true);
    }
}

#[derive(Clone)]
pub(crate) struct ShutdownToken(Option<tokio::sync::watch::Receiver<bool>>);

impl ShutdownToken {
    pub(crate) fn os_only() -> Self {
        Self(None)
    }

    pub(crate) async fn wait(&mut self) {
        match &mut self.0 {
            Some(rx) => {
                tokio::select! {
                    _ = os_shutdown_signal() => {}
                    _ = rx.wait_for(|&done| done) => {}
                }
            }
            None => os_shutdown_signal().await,
        }
    }
}

pub(crate) fn shutdown_channel() -> (ShutdownSignal, ShutdownToken) {
    let (tx, rx) = tokio::sync::watch::channel(false);
    (ShutdownSignal(tx), ShutdownToken(Some(rx)))
}

pub(crate) async fn serve_line_listeners(
    client_listener: TcpListener,
    admin_listener: Option<TcpListener>,
    events: tmpsc::Sender<Ev>,
    admin_token: Option<String>,
    mut shutdown: ShutdownToken,
) {
    let cap = Arc::new(Semaphore::new(MAX_CLIENT_CONNS));
    let admin_cap = Arc::new(Semaphore::new(MAX_ADMIN_CONNS));
    let client_policy = if admin_listener.is_some() {
        AuthPolicy::public_client(None)
    } else {
        AuthPolicy::public_client(admin_token.clone())
    };
    let admin_handle = admin_listener.map(|admin_listener| {
        let admin_events = events.clone();
        let admin_policy = AuthPolicy::admin(admin_token);
        tokio::spawn(async move {
            loop {
                let s = match admin_listener.accept().await {
                    Ok((s, _)) => s,
                    Err(err) => {
                        eprintln!("admin listener accept error: {err}");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                };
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
    let wait = shutdown.wait();
    tokio::pin!(wait);
    loop {
        tokio::select! {
            biased;
            _ = &mut wait => break,
            res = client_listener.accept() => {
                let s = match res {
                    Ok((s, _)) => s,
                    Err(err) => {
                        eprintln!("client listener accept error: {err}");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                };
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

pub(crate) enum ParseOutcome {
    Args(Box<Args>),
    Help,
}

pub(crate) fn parse_args(mut it: impl Iterator<Item = String>) -> Result<ParseOutcome, String> {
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
        if flag == "-h" || flag == "--help" {
            return Ok(ParseOutcome::Help);
        }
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
                leader_order = value
                    .split(',')
                    .map(|i| i.parse().map(NodeId).map_err(|e| format!("--leader-order: {e}")))
                    .collect::<Result<Vec<_>, _>>()?;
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
            "--shards" => {
                let n: usize = value.parse().map_err(|e| format!("--shards: {e}"))?;
                if n == 0 {
                    return Err("--shards must be >= 1".to_owned());
                }
                shards = n;
            }
            "--groups" => {
                let n: u64 = value.parse().map_err(|e| format!("--groups: {e}"))?;
                if n == 0 {
                    return Err("--groups must be >= 1".to_owned());
                }
                groups = Some(n);
            }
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
    let id = id.ok_or("--id is required")?;
    if members.is_empty() {
        return Err("--members is required".to_owned());
    }
    if !members.iter().chain(&peers).any(|&(i, _)| i == id) {
        return Err(format!("--id {id} is not listed in --members or --peers"));
    }
    if etcd.is_some() && (groups.is_some() || shards > 1) {
        return Err("--etcd is only supported in single-group mode".to_owned());
    }
    let mut ids: Vec<u32> = members.iter().chain(&peers).map(|(i, _)| *i).collect();
    ids.sort_unstable();
    if let Some(w) = ids.windows(2).find(|w| w[0] == w[1]) {
        return Err(format!("replica {} is listed twice in --members/--peers", w[0]));
    }
    let admin_token = resolve_admin_token(admin_token, std::env::var("QUEPAXA_ADMIN_TOKEN").ok());
    Ok(ParseOutcome::Args(Box::new(Args {
        id,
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
    })))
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
        cfg.retransmit_interval = Duration::from_millis(ms);
    }
    if let Some(ms) = args.hedge_min_ms {
        cfg.hedge_min = Duration::from_millis(ms);
    }
    if let Some(ms) = args.hedge_max_ms {
        cfg.hedge_max = Duration::from_millis(ms);
    }
    if args.placement {
        let mut placement = PlacementConfig::default();
        if let Some((sustain, hold)) = args.placement_periods {
            placement.sustain = Duration::from_millis(sustain);
            placement.hold = Duration::from_millis(hold);
        }
        cfg.placement = Some(placement);
    }
    if let Some(slots) = args.max_in_flight_slots {
        cfg.max_in_flight_slots = slots;
    }
    cfg.tune_in_flight_slots = args.tune_in_flight_slots;
    if let Some(bytes) = args.inline_batch_bytes {
        cfg.inline_batch_bytes = bytes;
    }
    cfg.follow_interval = match args.follow_ms {
        Some(0) => None,
        Some(ms) => Some(Duration::from_millis(ms)),
        None if !cfg.members.contains(&cfg.id) => Some(cfg.retransmit_interval),
        None => None,
    };
    cfg
}

fn resolve_admin_token(flag: Option<String>, env_val: Option<String>) -> Option<String> {
    flag.or_else(|| env_val.filter(|v| !v.is_empty()))
}

fn seed() -> [u8; 32] {
    let mut s = [0u8; 32];
    getrandom::fill(&mut s).expect("OS randomness");
    s
}

#[cfg(test)]
mod admin_token_tests {
    use super::resolve_admin_token;

    #[test]
    fn env_fallback_respects_flag_and_ignores_empty() {
        assert_eq!(resolve_admin_token(Some("cli".into()), Some("env".into())), Some("cli".into()));
        assert_eq!(resolve_admin_token(None, Some("env".into())), Some("env".into()));
        assert_eq!(resolve_admin_token(None, Some(String::new())), None);
        assert_eq!(resolve_admin_token(None, None), None);
    }
}

#[cfg(test)]
mod tests;
