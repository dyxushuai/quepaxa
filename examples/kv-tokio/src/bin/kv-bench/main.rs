//! Open-loop load generator for `kv-tokio` with the Go reference implementation's workload
//! shape: 17-byte commands (1-byte operation, 8-byte key, 8-byte value), 50/50 PUT/GET by
//! default, random keys from a 52-letter alphabet, Poisson arrivals.
//!
//! ```text
//! kv-bench --targets 127.0.0.1:7200,127.0.0.1:7201 --rate 20000 --secs 10 --conns 16 [--gets 0.5] [--size 17]
//! kv-bench --protocol etcd --targets 127.0.0.1:2379 --rate 5000 --secs 60 \
//!          [--timeline 100] [--fault-at 20] [--samples out.csv] [--start-at UNIX_MS] [--seed 1] \
//!          [--rate-at 30:0,60:5000]
//! ```
//!
//! `--size BYTES` sets the command size in the same terms, 1 + 8 + the
//! value, so a PUT's value is `BYTES - 9` long: 8 random letters padded with `x`.
//!
//! A replica's `Busy` (too many outstanding proposals) is counted as `busy`, not as an
//! error, and pauses that connection: 10 ms, doubling up to 200 ms while it keeps answering
//! `Busy`, until a request succeeds. Arrivals due during a pause are not sent and are
//! counted as `shed`, so the offered rate stays the schedule's.
//!
//! Prints achieved throughput and latency percentiles. Results are measurements of one
//! machine and configuration, not production claims.
//!
//! `--protocol etcd` drives etcd's v3 KV gRPC API instead (`kv-tokio --etcd`, or etcd), with
//! a range for each GET and a put for each PUT. There latency runs from each request's
//! intended send time, and late arrivals are still sent: `--timeline MS` prints per-interval
//! latency, `--fault-at SECS` the longest stretch without a completion after that time and
//! how long throughput was down, and `--samples FILE` writes every request as
//! `due_us,done_us,outcome`. `--start-at` starts the run at that wall-clock time (Unix
//! milliseconds), so a fault injector on the same host can share its time zero. `--seed`
//! (default 1) seeds arrivals and keys, so generators started together do not send in step.
//! `--rate-at SECS:RATE,...` changes the rate from those times into the run on (0 pauses).

mod etcd;
#[path = "../../pb.rs"]
mod pb;
mod timeline;

use timeline::percentile;

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

const LETTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

fn word(rng: &mut SplitMix) -> String {
    (0..8).map(|_| LETTERS[(rng.next() % 52) as usize] as char).collect()
}

fn command(rng: &mut SplitMix, gets: f64, size: usize) -> String {
    let key = word(rng);
    if rng.unit() < gets {
        return format!("GET {key}\n");
    }
    let mut cmd = format!("PUT {key} {}", word(rng));
    cmd.extend(std::iter::repeat_n('x', size - 17));
    cmd.push('\n');
    cmd
}

/// How long a connect, the final `STATS`, or the wait for in-flight replies may take.
const GRACE: Duration = Duration::from_secs(8);

#[derive(Default)]
struct Stats {
    latencies_us: Vec<u64>,
    errors: u64,
    /// Requests never answered within the grace period after the run (counted as errors).
    unanswered: u64,
    /// Arrivals skipped because the sender fell more than a second behind schedule.
    missed: u64,
    /// Requests the replica refused with `Busy`.
    busy: u64,
    /// Arrivals not sent because the connection was backing off after a `Busy`.
    shed: u64,
}

/// A connection's pause after `Busy`: until when, and how long the next one lasts.
struct Backoff {
    until: Option<Instant>,
    next: Duration,
}

const BACKOFF_MIN: Duration = Duration::from_millis(10);
const BACKOFF_MAX: Duration = Duration::from_millis(200);

/// The text of `quepaxa::Error::Busy` after `ERR `.
const BUSY: &str = "ERR too many outstanding proposals";

async fn connection(
    addr: SocketAddr,
    rate: f64,
    until: Instant,
    gets: f64,
    size: usize,
    seed: u64,
    stats: Arc<Mutex<Stats>>,
) {
    let Ok(Ok(s)) = tokio::time::timeout(GRACE, TcpStream::connect(addr)).await else {
        stats.lock().expect("stats lock poisoned").errors += 1;
        return;
    };
    let _ = s.set_nodelay(true);
    let (r, mut w) = s.into_split();
    let sent = Arc::new(Mutex::new(VecDeque::<Instant>::new()));
    let backoff = Arc::new(Mutex::new(Backoff { until: None, next: BACKOFF_MIN }));
    let reader_sent = sent.clone();
    let reader_stats = stats.clone();
    let reader_backoff = backoff.clone();
    let reader = tokio::spawn(async move {
        let mut lines = BufReader::new(r).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let Some(at) = reader_sent.lock().expect("sent lock poisoned").pop_front() else { continue };
            let mut st = reader_stats.lock().expect("stats lock poisoned");
            let mut b = reader_backoff.lock().expect("backoff lock poisoned");
            if line.starts_with(BUSY) {
                st.busy += 1;
                b.until = Some(Instant::now() + b.next);
                b.next = (b.next * 2).min(BACKOFF_MAX);
            } else if line.starts_with("ERR") {
                st.errors += 1;
            } else {
                b.next = BACKOFF_MIN;
                st.latencies_us.push(at.elapsed().as_micros() as u64);
            }
        }
    });
    let mut rng = SplitMix(seed);
    let mut next = Instant::now();
    let mut write_failed = false;
    loop {
        // Exponential inter-arrival times give a Poisson process (open loop).
        let gap_s = -(1.0 - rng.unit()).ln() / rate;
        let Ok(gap) = Duration::try_from_secs_f64(gap_s) else { break };
        next = match next.checked_add(gap) {
            Some(t) if t < until => t,
            _ => break,
        };
        tokio::time::sleep_until(next.into()).await;
        if Instant::now() > next + Duration::from_secs(1) {
            stats.lock().expect("stats lock poisoned").missed += 1;
            continue;
        }
        if backoff.lock().expect("backoff lock poisoned").until.is_some_and(|u| Instant::now() < u) {
            stats.lock().expect("stats lock poisoned").shed += 1;
            continue;
        }
        sent.lock().expect("sent lock poisoned").push_back(Instant::now());
        // A server that stops reading must not hold the run past its end.
        let cmd = command(&mut rng, gets, size);
        let write = w.write_all(cmd.as_bytes());
        if !matches!(tokio::time::timeout_at((until + GRACE).into(), write).await, Ok(Ok(()))) {
            write_failed = true;
            break;
        }
    }
    // Give in-flight requests a grace period, then count the rest as unanswered.
    let grace = Instant::now() + GRACE;
    while !sent.lock().expect("sent lock poisoned").is_empty() && Instant::now() < grace && !write_failed {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    reader.abort();
    let _ = reader.await;
    let _ = w.shutdown().await;
    let left = sent.lock().expect("sent lock poisoned").len() as u64;
    stats.lock().expect("stats lock poisoned").unanswered += left;
}

/// The etcd run's summary, in the line protocol's format plus what happened over time.
fn report(
    samples: &[timeline::Sample],
    end_us: u64,
    rate: f64,
    secs: f64,
    timeline_ms: Option<u64>,
    fault_at: Option<f64>,
    samples_path: Option<&str>,
) -> std::io::Result<()> {
    use timeline::Outcome;
    let mut lat: Vec<u64> =
        samples.iter().filter(|s| s.outcome == Outcome::Ok).map(|s| s.latency_us()).collect();
    lat.sort_unstable();
    let count = |o| samples.iter().filter(|s| s.outcome == o).count();
    println!(
        "offered={rate:.0}/s completed={} throughput={:.0}/s errors={} unanswered={} missed=0 p50={}us p90={}us p99={}us max={}us",
        lat.len(),
        lat.len() as f64 / secs,
        count(Outcome::Error),
        count(Outcome::Unanswered),
        percentile(&lat, 0.5),
        percentile(&lat, 0.9),
        percentile(&lat, 0.99),
        lat.last().copied().unwrap_or(0),
    );
    if let Some(at) = fault_at {
        let fault_us = (at * 1e6) as u64;
        // Up to the last arrival: completions fall off after it whatever the cluster does.
        let last_arrival = end_us.min((secs * 1e6) as u64);
        let gap = timeline::longest_gap_us(samples, fault_us, last_arrival);
        let degraded = timeline::degraded_us(samples, fault_us, last_arrival, 250_000);
        println!("fault_at={at}s longest_gap={}ms degraded={}ms", gap / 1000, degraded / 1000);
    }
    if let Some(ms) = timeline_ms {
        println!("interval_start_ms,completed,errors,p50_us,p99_us,max_us");
        for (start, ok, err, p50, p99, max) in timeline::intervals(samples, ms * 1000) {
            println!("{},{ok},{err},{p50},{p99},{max}", start / 1000);
        }
    }
    if let Some(path) = samples_path {
        let mut out = String::from("due_us,done_us,outcome\n");
        for s in samples {
            out += &format!("{},{},{:?}\n", s.due_us, s.done_us, s.outcome);
        }
        std::fs::write(path, out)?;
    }
    Ok(())
}

/// `SECS:RATE[,SECS:RATE...]`, in increasing time order.
fn parse_rate_at(v: &str) -> Result<Vec<(f64, f64)>, String> {
    let steps = v
        .split(',')
        .map(|step| {
            let (secs, rate) = step.split_once(':').ok_or(format!("{step}: expected SECS:RATE"))?;
            let secs: f64 = secs.parse().map_err(|e| format!("{step}: {e}"))?;
            let rate: f64 = rate.parse().map_err(|e| format!("{step}: {e}"))?;
            if !secs.is_finite() || !rate.is_finite() || secs < 0.0 || rate < 0.0 {
                return Err(format!("{step}: expected finite non-negative SECS:RATE"));
            }
            Ok((secs, rate))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if steps.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err(format!("{v}: steps must be in increasing time order"));
    }
    Ok(steps)
}

const USAGE: &str = "\
Usage: kv-bench --targets HOST:PORT[,...] [OPTIONS]

Options:
  --rate N               Requests per second (default: 1000)
  --secs N               Run duration in seconds (default: 10)
  --conns N              Concurrent connections >= 1 (default: 8)
  --gets FRAC            GET fraction in [0.0, 1.0] (default: 0.5)
  --protocol lines|etcd  Wire protocol (default: lines)
  --size BYTES           Command size >= 17 (default: 17)
  --timeline MS          Per-interval latency bucket width in ms (etcd)
  --fault-at SECS        Fault time in seconds (etcd)
  --samples PATH         Write CSV samples (etcd)
  --start-at UNIX_MS     Start wall-clock timestamp in Unix ms (etcd)
  --seed N               RNG seed (default: 1)
  --rate-at SECS:RATE    Step rate schedule (etcd)
  -h, --help             Show this help";

fn exit_usage(msg: impl std::fmt::Display) -> ! {
    eprintln!("kv-bench: {msg}");
    std::process::exit(2);
}

#[tokio::main]
async fn main() {
    let mut targets: Vec<SocketAddr> = Vec::new();
    let (mut rate, mut secs, mut conns, mut gets): (f64, f64, usize, f64) = (1000.0, 10.0, 8, 0.5);
    let (mut protocol, mut samples_path, mut timeline_ms, mut fault_at, mut start_at) =
        (String::from("lines"), None, None, None, None);
    let mut seed: u64 = 1;
    let mut size: usize = 17;
    let mut rate_at = Vec::new();
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut next_val = || it.next().unwrap_or_else(|| exit_usage(format!("{flag} needs a value")));
        match flag.as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                return;
            }
            "--targets" => {
                targets = next_val()
                    .split(',')
                    .map(|a| a.parse().unwrap_or_else(|e| exit_usage(format!("--targets {a:?}: {e}"))))
                    .collect();
            }
            "--rate" => rate = next_val().parse().unwrap_or_else(|e| exit_usage(format!("--rate: {e}"))),
            "--secs" => secs = next_val().parse().unwrap_or_else(|e| exit_usage(format!("--secs: {e}"))),
            "--conns" => conns = next_val().parse().unwrap_or_else(|e| exit_usage(format!("--conns: {e}"))),
            "--gets" => gets = next_val().parse().unwrap_or_else(|e| exit_usage(format!("--gets: {e}"))),
            "--protocol" => protocol = next_val(),
            "--samples" => samples_path = Some(next_val()),
            "--timeline" => {
                timeline_ms =
                    Some(next_val().parse::<u64>().unwrap_or_else(|e| exit_usage(format!("--timeline: {e}"))))
            }
            "--fault-at" => {
                fault_at =
                    Some(next_val().parse::<f64>().unwrap_or_else(|e| exit_usage(format!("--fault-at: {e}"))))
            }
            "--start-at" => {
                let ms = next_val().parse().unwrap_or_else(|e| exit_usage(format!("--start-at: {e}")));
                start_at = Some(
                    std::time::UNIX_EPOCH
                        .checked_add(Duration::from_millis(ms))
                        .unwrap_or_else(|| exit_usage("--start-at: timestamp out of range")),
                );
            }
            "--seed" => seed = next_val().parse().unwrap_or_else(|e| exit_usage(format!("--seed: {e}"))),
            "--size" => size = next_val().parse().unwrap_or_else(|e| exit_usage(format!("--size: {e}"))),
            "--rate-at" => rate_at
                .extend(parse_rate_at(&next_val()).unwrap_or_else(|e| exit_usage(format!("--rate-at: {e}")))),
            other => exit_usage(format!("unknown flag {other}")),
        }
    }
    if targets.is_empty() {
        exit_usage("--targets is required");
    }
    if !(rate.is_finite() && rate > 0.0) {
        exit_usage("--rate must be > 0");
    }
    let run_dur = Duration::try_from_secs_f64(secs)
        .ok()
        .filter(|_| secs.is_finite() && secs > 0.0)
        .unwrap_or_else(|| exit_usage("--secs must be finite and > 0"));
    if conns == 0 {
        exit_usage("--conns must be >= 1");
    }
    let per_conn_rate = rate / conns as f64;
    if !(per_conn_rate.is_finite() && per_conn_rate > 0.0) {
        exit_usage("--rate / --conns must be positive");
    }
    if !(0.0..=1.0).contains(&gets) {
        exit_usage("--gets must be in [0.0, 1.0]");
    }
    if size < 17 {
        exit_usage("--size must be at least 17 bytes (an 8-byte value)");
    }
    if let Some(ms) = timeline_ms
        && (ms == 0 || ms.checked_mul(1000).is_none())
    {
        exit_usage("--timeline must be > 0 ms and fit in microseconds");
    }
    if let Some(at) = fault_at
        && (!at.is_finite() || at <= 0.0 || at > secs)
    {
        exit_usage("--fault-at must be finite and in (0, --secs]");
    }
    if rate_at.windows(2).any(|w| w[0].0 >= w[1].0) {
        exit_usage("--rate-at steps must be in increasing time order across flags");
    }
    if samples_path.as_deref() == Some("") {
        exit_usage("--samples path must not be empty");
    }
    match protocol.as_str() {
        "lines" => {
            if start_at.is_some()
                || !rate_at.is_empty()
                || timeline_ms.is_some()
                || fault_at.is_some()
                || samples_path.is_some()
            {
                exit_usage(
                    "--start-at, --rate-at, --timeline, --fault-at, and --samples require --protocol etcd",
                );
            }
        }
        "etcd" => {
            let load = etcd::Load { targets, rate, rate_at, secs, conns, gets, size, start_at, seed };
            let (samples, end_us) = match etcd::run(&load).await {
                Ok(out) => out,
                Err(e) => exit_usage(e),
            };
            if let Err(e) =
                report(&samples, end_us, rate, secs, timeline_ms, fault_at, samples_path.as_deref())
            {
                eprintln!("kv-bench: failed to write --samples: {e}");
                std::process::exit(1);
            }
            return;
        }
        other => exit_usage(format!("--protocol: expected lines or etcd, not {other}")),
    }
    let stats = Arc::new(Mutex::new(Stats::default()));
    let start = Instant::now();
    let until = start + run_dur;
    let tasks: Vec<_> = (0..conns)
        .map(|c| {
            let addr = targets[c % targets.len()];
            tokio::spawn(connection(
                addr,
                per_conn_rate,
                until,
                gets,
                size,
                seed.wrapping_add(c as u64),
                stats.clone(),
            ))
        })
        .collect();
    for t in tasks {
        if let Err(e) = t.await {
            eprintln!("kv-bench: worker task failed: {e}");
            std::process::exit(1);
        }
    }
    {
        let mut st = stats.lock().expect("stats lock poisoned");
        st.latencies_us.sort_unstable();
        let done = st.latencies_us.len();
        println!(
            "offered={rate:.0}/s completed={done} throughput={:.0}/s errors={} unanswered={} missed={} p50={}us p90={}us p99={}us max={}us busy={} shed={}",
            done as f64 / secs,
            st.errors,
            st.unanswered,
            st.missed,
            percentile(&st.latencies_us, 0.5),
            percentile(&st.latencies_us, 0.9),
            percentile(&st.latencies_us, 0.99),
            st.latencies_us.last().copied().unwrap_or(0),
            st.busy,
            st.shed,
        );
    }
    for addr in targets {
        let stats = async {
            let (r, mut w) = TcpStream::connect(addr).await.ok()?.into_split();
            w.write_all(b"STATS\n").await.ok()?;
            BufReader::new(r).lines().next_line().await.ok()?
        };
        match tokio::time::timeout(GRACE, stats).await {
            Ok(Some(line)) => println!("{addr} {line}"),
            _ => println!("{addr} no STATS within {GRACE:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::parse_rate_at;

    #[test]
    fn rate_steps_parse_in_order() {
        assert_eq!(parse_rate_at("10:200,40:0"), Ok(vec![(10.0, 200.0), (40.0, 0.0)]));
    }

    #[test]
    fn malformed_or_unordered_rate_steps_are_rejected() {
        for bad in ["10", "x:1", "10:-1", "NaN:1", "inf:1", "10:inf", "10:NaN", "40:1,10:2", "10:1,10:2"] {
            assert!(parse_rate_at(bad).is_err(), "{bad}");
        }
    }
}
