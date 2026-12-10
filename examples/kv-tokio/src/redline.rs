//! Quantitative multi-group redline benchmark suite (`idle-groups`, `wal-scaling`,
//! `snapshot-isolation`), invoked via `multi-bench` or `kv-tokio redline`.

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use quepaxa::{Config, NodeId};
use quepaxa_multi::{GroupId, GroupSpec, SnapshotBudgetConfig};
use tokio::net::TcpListener;

use crate::client::{Cmd, Reply};
use crate::multi_node::{MultiNodeConfig, MultiNodeHandle, group_config_for, start_multi_node};
use crate::ops::{Applied, Request, Response};
use crate::peer_io::router::InboundRouter;
use crate::peer_io::{self, Peers};
use crate::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    IdleGroups,
    WalScaling,
    SnapshotIsolation,
}

struct RedlineArgs {
    mode: Mode,
    groups: u64,
    shards: Vec<usize>,
    secs: u64,
    snap_mb: usize,
    rate: u64,
    io_uring: bool,
    data: Option<PathBuf>,
}

const REDLINE_USAGE: &str = "\
Usage: kv-tokio redline --mode <idle-groups|wal-scaling|snapshot-isolation> [OPTIONS]
  --groups N           Groups per cluster       --shards LIST      Comma-separated shard counts
  --secs N             Duration in seconds      --snap-mb N        MiB per snapshot
  --rate N             Foreground ops/s (400)   --io-uring on|off  Linux io_uring WAL (on)
  --data DIR           Temp base dir            -h, --help         Show help";

fn parse_args(mut it: impl Iterator<Item = String>) -> Result<Option<RedlineArgs>, String> {
    let (mut mode, mut groups, mut shards, mut secs) = (None, None, None, None);
    let (mut snap_mb, mut rate, mut io_uring, mut data) = (4usize, 400u64, true, None);

    while let Some(flag) = it.next() {
        let mut next_val = || it.next().ok_or_else(|| format!("{flag} requires a value"));
        match flag.as_str() {
            "-h" | "--help" => {
                println!("{REDLINE_USAGE}");
                return Ok(None);
            }
            "--mode" => {
                let val = next_val()?;
                mode = Some(match val.as_str() {
                    "idle-groups" => Mode::IdleGroups,
                    "wal-scaling" => Mode::WalScaling,
                    "snapshot-isolation" => Mode::SnapshotIsolation,
                    other => return Err(format!("unknown mode {other}")),
                });
            }
            "--groups" => {
                let n: u64 = next_val()?.parse().map_err(|e| format!("--groups: {e}"))?;
                if n == 0 {
                    return Err("--groups must be >= 1".to_owned());
                }
                groups = Some(n);
            }
            "--shards" => {
                let parsed = next_val()?
                    .split(',')
                    .map(|s| s.parse::<usize>().map(|n| n.max(1)).map_err(|e| format!("--shards: {e}")))
                    .collect::<Result<Vec<_>, _>>()?;
                shards = Some(parsed);
            }
            "--secs" => secs = Some(next_val()?.parse::<u64>().map_err(|e| format!("--secs: {e}"))?.max(1)),
            "--snap-mb" => {
                snap_mb = next_val()?.parse::<usize>().map_err(|e| format!("--snap-mb: {e}"))?.max(1)
            }
            "--rate" => rate = next_val()?.parse::<u64>().map_err(|e| format!("--rate: {e}"))?.max(1),
            "--io-uring" => {
                io_uring = match next_val()?.as_str() {
                    "on" => true,
                    "off" => false,
                    _ => return Err("--io-uring: expected on or off".to_owned()),
                };
            }
            "--data" => data = Some(PathBuf::from(next_val()?)),
            other => return Err(format!("unknown flag {other}")),
        }
    }
    let mode = mode.ok_or("--mode <idle-groups|wal-scaling|snapshot-isolation> is required")?;
    let (d_groups, d_shards, d_secs) = match mode {
        Mode::IdleGroups => (1024, vec![4], 10),
        Mode::WalScaling => (32, vec![1, 2, 4, 8], 5),
        Mode::SnapshotIsolation => (2, vec![2], 8),
    };
    Ok(Some(RedlineArgs {
        mode,
        groups: groups.unwrap_or(d_groups),
        shards: shards.unwrap_or(d_shards),
        secs: secs.unwrap_or(d_secs),
        snap_mb,
        rate,
        io_uring,
        data,
    }))
}

fn cpu_time_us() -> u64 {
    #[cfg(unix)]
    {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // SAFETY: `usage` points to valid `libc::rusage` storage and `RUSAGE_SELF` is valid.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } == 0 {
            // SAFETY: `getrusage` succeeded and initialized `usage`.
            let u = unsafe { usage.assume_init() };
            return ((u.ru_utime.tv_sec + u.ru_stime.tv_sec) as u64) * 1_000_000
                + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) as u64;
        }
    }
    0
}

fn put_cmd(key: Vec<u8>, value: &[u8]) -> Cmd {
    Cmd::Write(Request::Put { key, value: value.to_vec(), prev_kv: false })
}

fn temp_work_dir(base: Option<&Path>, tag: &str) -> PathBuf {
    let root = base.map_or_else(std::env::temp_dir, Path::to_path_buf);
    let dir = root.join(format!("qpx-redline-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create redline temp dir");
    dir
}

fn make_cfg(id: u32, count: u32) -> Config {
    let members = (0..count).map(NodeId).collect();
    let mut cfg = Config::new([1; 16], NodeId(id), members, [id as u8 + 3; 32]);
    cfg.max_outstanding_proposals = 1 << 14;
    cfg.follow_interval = 0;
    cfg.probe_peer_rtt = false;
    cfg
}

async fn start_tcp_cluster_with(
    nodes: u32,
    shards: usize,
    groups: u64,
    io_uring: bool,
    root: &Path,
    straggler_bytes: Option<u64>,
    snap_budget: Option<SnapshotBudgetConfig>,
) -> (Vec<Arc<MultiNodeHandle>>, Vec<Arc<Peers>>) {
    let mut listeners = Vec::with_capacity(nodes as usize);
    let mut addrs: Vec<(u32, SocketAddr)> = Vec::with_capacity(nodes as usize);
    for id in 0..nodes {
        let l = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
        addrs.push((id, l.local_addr().expect("local addr")));
        listeners.push(l);
    }

    let mut handles = Vec::with_capacity(nodes as usize);
    let mut all_peers = Vec::with_capacity(nodes as usize);
    for (id, listener) in listeners.into_iter().enumerate() {
        let (peers, _) = peer_io::tcp_peers(id as u32, addrs.clone(), None);
        let peers = Arc::new(peers);
        let mut ncfg =
            MultiNodeConfig::new(shards, groups, root.join(format!("n{id}")), make_cfg(id as u32, nodes));
        ncfg.bootstrap = true;
        ncfg.wal.prefer_io_uring = io_uring;
        if let Some(b) = straggler_bytes {
            ncfg.straggler_durable_bytes = Some(b);
            ncfg.straggler_cooldown_ns = Some(1_000_000);
        }
        if let Some(sb) = snap_budget {
            ncfg.snapshot_budget = sb;
        }
        let handle = Arc::new(start_multi_node(ncfg, peers.clone()).expect("start multi node"));
        peer_io::tcp::spawn_tcp_inbound_routed(listener, InboundRouter::Multi(handle.router()), None);
        handles.push(handle);
        all_peers.push(peers);
    }
    (handles, all_peers)
}

async fn run_idle_groups(args: &RedlineArgs) -> Result<(), String> {
    let shards = args.shards[0];
    let dir = temp_work_dir(args.data.as_deref(), "idle");
    let t_start = Instant::now();
    let (handles, _peers) =
        start_tcp_cluster_with(3, shards, args.groups, args.io_uring, &dir, None, None).await;

    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if handles.iter().all(|h| h.all_idle()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let settled = handles.iter().all(|h| h.all_idle());
    let settle_ms = t_start.elapsed().as_millis();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let sum_wakeups = |hs: &[Arc<MultiNodeHandle>]| -> (u64, u64) {
        hs.iter().fold((0, 0), |(w, t), h| {
            let (hw, ht) = h.wakeup_counts();
            (w + hw, t + ht)
        })
    };

    let cpu0 = cpu_time_us();
    let (w0, t0) = sum_wakeups(&handles);
    tokio::time::sleep(Duration::from_secs(args.secs)).await;
    let (w1, t1) = sum_wakeups(&handles);
    let cpu1 = cpu_time_us();

    let wakeups = w1 - w0;
    let timeouts = t1 - t0;
    let cpu_ms = (cpu1.saturating_sub(cpu0)) as f64 / 1000.0;
    let cpu_pct = cpu_ms / (args.secs as f64 * 1000.0) * 100.0;
    let pass = settled && wakeups == 0 && timeouts == 0 && cpu_pct < 1.0;

    handles.iter().for_each(|h| h.shutdown());
    let _ = fs::remove_dir_all(&dir);

    println!(
        "REDLINE idle-groups: nodes=3 groups={} shards={} settled={} settle_ms={} window_s={} wakeups={} timeout_wakeups={} cpu_ms={:.2} cpu_pct={:.4}% verdict={}",
        args.groups,
        shards,
        settled,
        settle_ms,
        args.secs,
        wakeups,
        timeouts,
        cpu_ms,
        cpu_pct,
        if pass { "PASS" } else { "FAIL" }
    );
    if pass { Ok(()) } else { Err("idle-groups redline failed".to_owned()) }
}

async fn run_wal_scaling(args: &RedlineArgs) -> Result<(), String> {
    let dir = temp_work_dir(args.data.as_deref(), "wal");
    let mut base_tput: Option<f64> = None;
    let mut all_pass = true;

    for &s in &args.shards {
        let sdir = dir.join(format!("s{s}"));
        let peers = Arc::new(Peers::default());
        let mut ncfg = MultiNodeConfig::new(s, args.groups, sdir, make_cfg(0, 1));
        ncfg.bootstrap = true;
        ncfg.wal.prefer_io_uring = args.io_uring;
        let handle = Arc::new(start_multi_node(ncfg, peers).expect("start wal scaling node"));

        // Wait for initial group incarnation persists to settle before timing.
        let settle_end = Instant::now() + Duration::from_secs(5);
        while Instant::now() < settle_end && !handle.all_idle() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let stop = Arc::new(AtomicBool::new(false));
        let ok_commits = Arc::new(AtomicU64::new(0));
        // Hold total offered concurrency constant across shard counts (64 tasks * 8 pipelined = 512).
        const WORKERS: usize = 64;
        let mut tasks = Vec::with_capacity(WORKERS);
        let t0 = Instant::now();
        for w in 0..WORKERS {
            let h = handle.clone();
            let stop = stop.clone();
            let ok = ok_commits.clone();
            let groups = args.groups;
            tasks.push(tokio::spawn(async move {
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let mut inflight = Vec::with_capacity(8);
                    for p in 0..8u64 {
                        let gid = GroupId(((w as u64 + seq + p) % groups) + 1);
                        let key = format!("k-{w}-{}", (seq + p) % 256).into_bytes();
                        inflight.push(h.submit_client(gid, put_cmd(key, b"val12345")));
                    }
                    seq += 8;
                    for rx in inflight {
                        if matches!(rx.await, Ok(Reply::Done(Applied { response: Response::Put { .. }, .. })))
                        {
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }));
        }
        tokio::time::sleep(Duration::from_secs(args.secs)).await;
        stop.store(true, Ordering::Release);
        for t in tasks {
            let _ = t.await;
        }
        let dt = t0.elapsed().as_secs_f64();
        let commits = ok_commits.load(Ordering::Relaxed);
        let wm = handle.wal().metrics();
        handle.shutdown();

        let commits_s = commits as f64 / dt;
        let fsyncs = wm.fsync_count;
        let (fsync_s, coalesce) =
            if fsyncs > 0 { (fsyncs as f64 / dt, commits as f64 / fsyncs as f64) } else { (0.0, 0.0) };
        let scale = match base_tput {
            None => {
                base_tput = Some(commits_s);
                1.0
            }
            Some(b) => commits_s / b.max(1.0),
        };
        let pass = fsyncs > 0 && coalesce >= 5.0;
        if !pass {
            all_pass = false;
        }
        println!(
            "REDLINE wal-scaling: nodes=1(wal-isolation) shards={s} groups={} workers={WORKERS} backend={} commits={commits} commits_s={commits_s:.1} fsyncs={fsyncs} fsync_s={fsync_s:.1} commits_per_fsync={coalesce:.2}x scale={scale:.2}x verdict={}",
            args.groups,
            wm.backend,
            if pass { "PASS" } else { "FAIL" }
        );
    }

    let _ = fs::remove_dir_all(&dir);
    if all_pass { Ok(()) } else { Err("wal-scaling fsync or coalescing failed".to_owned()) }
}

async fn drive_foreground(handle: &Arc<MultiNodeHandle>, group: GroupId, secs: u64, rate: u64) -> Vec<u64> {
    let interval = Duration::from_secs_f64(1.0 / rate as f64);
    let end = Instant::now() + Duration::from_secs(secs);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<(Instant, tokio::sync::oneshot::Receiver<Reply>)>(4096);
    let collector = tokio::spawn(async move {
        let mut lats = Vec::with_capacity((secs * rate) as usize);
        while let Some((due, reply_rx)) = rx.recv().await {
            if matches!(reply_rx.await, Ok(Reply::Done(Applied { response: Response::Put { .. }, .. }))) {
                lats.push(due.elapsed().as_micros() as u64);
            }
        }
        lats
    });
    let mut next = Instant::now();
    let mut seq = 0u64;
    while next < end {
        let now = Instant::now();
        if now < next {
            tokio::time::sleep(next - now).await;
        }
        let cmd = put_cmd(format!("fg-{}", seq % 128).into_bytes(), b"fg-value");
        seq += 1;
        if tx.send((next, handle.submit_client(group, cmd))).await.is_err() {
            break;
        }
        next += interval;
    }
    drop(tx);
    let mut lats = collector.await.unwrap_or_default();
    lats.sort_unstable();
    lats
}

fn pct_ms(sorted_us: &[u64], pct: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = (((sorted_us.len() - 1) as f64) * pct).round() as usize;
    sorted_us[idx] as f64 / 1000.0
}

async fn run_snapshot_isolation(args: &RedlineArgs) -> Result<(), String> {
    const NEIGHBORS: u64 = 8;
    let dir = temp_work_dir(args.data.as_deref(), "snap");
    let snap_bytes = (args.snap_mb as u64) * 1024 * 1024;
    let compact_trigger = (snap_bytes * 3 / 4).max(512 * 1024);
    let budget = SnapshotBudgetConfig::new(1, 32 * 1024 * 1024);
    let (handles, peers) =
        start_tcp_cluster_with(3, 2, 1, args.io_uring, &dir, Some(compact_trigger), Some(budget)).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    for i in 0..16u32 {
        let _ = handles[0].submit_client(GroupId(1), put_cmd(format!("warm-{i}").into_bytes(), b"w")).await;
    }

    let phase_secs = (args.secs / 2).max(1);
    let base_lats = drive_foreground(&handles[0], GroupId(1), phase_secs, args.rate).await;

    // Seed and compact real neighbor groups (GroupId(2..=9)) on quorum {0, 1} while node 2 lags.
    let base_cfgs = [make_cfg(0, 3), make_cfg(1, 3), make_cfg(2, 3)];
    let mut seed_tasks = Vec::with_capacity(NEIGHBORS as usize);
    let chunk_val = vec![0xABu8; 512 * 1024];
    let writes_per_group = (args.snap_mb * 2).max(4);
    for g_idx in 2..=(1 + NEIGHBORS) {
        let gid = GroupId(g_idx);
        let _ = handles[0].create_group(GroupSpec::new(gid, group_config_for(&base_cfgs[0], gid))).await;
        let _ = handles[1].create_group(GroupSpec::new(gid, group_config_for(&base_cfgs[1], gid))).await;
        let h0 = handles[0].clone();
        let val = chunk_val.clone();
        seed_tasks.push(tokio::spawn(async move {
            for i in 0..writes_per_group {
                let cmd = put_cmd(format!("n-{g_idx}-{i:04}").into_bytes(), &val);
                let _ = h0.submit_client(gid, cmd).await;
            }
        }));
    }
    for t in seed_tasks {
        let _ = t.await;
    }
    let settle_end = Instant::now() + Duration::from_secs(10);
    while Instant::now() < settle_end && (!handles[0].all_idle() || !handles[1].all_idle()) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let bytes0 = peers[0].sent_bytes(2) + peers[1].sent_bytes(2);
    let inst0 = handles[2].snapshots_installed();

    let h0 = handles[0].clone();
    let h2 = handles[2].clone();
    let cfg2 = base_cfgs[2].clone();
    let stagger_ms = ((phase_secs * 700) / NEIGHBORS).max(40);
    let snap_driver = tokio::spawn(async move {
        for g_idx in 2..=(1 + NEIGHBORS) {
            let gid = GroupId(g_idx);
            let _ = h2.create_group(GroupSpec::new(gid, group_config_for(&cfg2, gid))).await;
            let cmd = put_cmd(format!("trig-{g_idx}").into_bytes(), b"sync");
            let _ = h0.submit_client(gid, cmd).await;
            tokio::time::sleep(Duration::from_millis(stagger_ms)).await;
        }
    });

    let snap_lats = drive_foreground(&handles[0], GroupId(1), phase_secs, args.rate).await;
    let _ = snap_driver.await;
    let drain_end = Instant::now() + Duration::from_secs(2);
    while Instant::now() < drain_end && handles[2].snapshots_installed().saturating_sub(inst0) < NEIGHBORS {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let bytes_tx = (peers[0].sent_bytes(2) + peers[1].sent_bytes(2)).saturating_sub(bytes0);
    let installed = handles[2].snapshots_installed().saturating_sub(inst0);
    handles.iter().for_each(|h| h.shutdown());
    let _ = fs::remove_dir_all(&dir);

    let base_p50 = pct_ms(&base_lats, 0.50);
    let base_p99 = pct_ms(&base_lats, 0.99);
    let snap_p50 = pct_ms(&snap_lats, 0.50);
    let snap_p99 = pct_ms(&snap_lats, 0.99);
    let ratio = snap_p99 / base_p99.max(0.05);
    let pass =
        !snap_lats.is_empty() && installed > 0 && bytes_tx > 0 && snap_p99 <= (base_p99 * 3.0).max(20.0);

    println!(
        "REDLINE snapshot-isolation: snap_mb={} neighbor_groups={NEIGHBORS} installed={installed} bytes_tx={bytes_tx} base_n={} base_p50_ms={base_p50:.2} base_p99_ms={base_p99:.2} snap_n={} snap_p50_ms={snap_p50:.2} snap_p99_ms={snap_p99:.2} p99_ratio={ratio:.2}x verdict={}",
        args.snap_mb,
        base_lats.len(),
        snap_lats.len(),
        if pass { "PASS" } else { "FAIL" }
    );
    if pass { Ok(()) } else { Err("snapshot-isolation failed".to_owned()) }
}

/// CLI entrypoint (`kv-tokio redline ...`).
pub async fn run_cli() {
    let args = match parse_args(std::env::args().skip(2)) {
        Ok(Some(a)) => a,
        Ok(None) => return,
        Err(e) => {
            eprintln!("multi-bench: {e}");
            std::process::exit(2);
        }
    };
    let res = match args.mode {
        Mode::IdleGroups => run_idle_groups(&args).await,
        Mode::WalScaling => run_wal_scaling(&args).await,
        Mode::SnapshotIsolation => run_snapshot_isolation(&args).await,
    };
    if let Err(e) = res {
        eprintln!("multi-bench: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::parse_args;

    #[test]
    fn groups_zero_is_rejected() {
        let err = parse_args(["--mode", "wal-scaling", "--groups", "0"].into_iter().map(str::to_owned))
            .err()
            .expect("--groups 0 must fail");
        assert!(err.contains("--groups must be >= 1"), "{err}");
        assert!(
            parse_args(["--mode", "wal-scaling", "--groups", "2"].into_iter().map(str::to_owned)).is_ok()
        );
    }
}
