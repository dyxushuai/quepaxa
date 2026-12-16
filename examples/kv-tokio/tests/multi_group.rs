//! End-to-end integration tests for `--bootstrap` anti-amnesia, admin isolation, and multi-group
//! `kv-tokio` (`--groups`, `--shards`, `@<gid>`, `SPLIT`, `MERGE`, and restart recovery).

mod common;

use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const TOKEN: &str = "mg-secret-token";
static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let seq = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("kv-tokio-{tag}-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct MgCluster {
    peers: Vec<u16>,
    clients: Vec<u16>,
    admins: Vec<u16>,
    _locks: Vec<File>,
    dir: TempDir,
    nodes: Vec<Option<Child>>,
}

impl MgCluster {
    fn start(n: usize, shards: usize, groups: u64) -> Self {
        let (mut ports, locks) = common::reserve_ports(3 * n);
        let admins = ports.split_off(2 * n);
        let clients = ports.split_off(n);
        let peers = ports;
        let mut c = Self {
            peers,
            clients,
            admins,
            _locks: locks,
            dir: TempDir::new("mg"),
            nodes: std::iter::repeat_with(|| None).take(n).collect(),
        };
        for i in 0..n {
            c.spawn_node(i, shards, groups, true);
        }
        c
    }

    fn spawn_node(&mut self, i: usize, shards: usize, groups: u64, bootstrap: bool) {
        let members: Vec<String> =
            self.peers.iter().enumerate().map(|(j, p)| format!("{j}=127.0.0.1:{p}")).collect();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kv-tokio"));
        cmd.args([
            "--id",
            &i.to_string(),
            "--members",
            &members.join(","),
            "--client",
            &format!("127.0.0.1:{}", self.clients[i]),
            "--admin-listen",
            &format!("127.0.0.1:{}", self.admins[i]),
            "--admin-token",
            TOKEN,
            "--shards",
            &shards.to_string(),
            "--groups",
            &groups.to_string(),
            "--io-uring",
            "off",
            "--data",
            self.dir.0.join(format!("n{i}")).to_str().unwrap(),
        ]);
        if bootstrap {
            cmd.arg("--bootstrap");
        }
        self.nodes[i] = Some(cmd.spawn().unwrap());
    }

    fn kill_all(&mut self) {
        for slot in &mut self.nodes {
            if let Some(mut child) = slot.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    fn client_once(&self, i: usize, line: &str) -> String {
        let mut s = TcpStream::connect(("127.0.0.1", self.clients[i])).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(format!("{line}\n").as_bytes()).unwrap();
        let mut out = String::new();
        BufReader::new(&s).read_line(&mut out).unwrap();
        out.trim().to_owned()
    }

    fn client_retry(&self, i: usize, line: &str) -> String {
        let dl = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(mut s) = TcpStream::connect(("127.0.0.1", self.clients[i])).and_then(|s| {
                if s.local_addr().ok() == s.peer_addr().ok() {
                    Err(std::io::Error::other("self-connect"))
                } else {
                    Ok(s)
                }
            }) {
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                if s.write_all(format!("{line}\n").as_bytes()).is_ok() {
                    let mut out = String::new();
                    if BufReader::new(&s).read_line(&mut out).is_ok()
                        && !out.is_empty()
                        && !out.starts_with("ERR")
                    {
                        return out.trim().to_owned();
                    }
                }
            }
            assert!(Instant::now() < dl, "client {i} timed out on {line}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn client_any_retry(&self, i: usize, line: &str) -> String {
        let dl = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(mut s) = TcpStream::connect(("127.0.0.1", self.clients[i])).and_then(|s| {
                if s.local_addr().ok() == s.peer_addr().ok() {
                    Err(std::io::Error::other("self-connect"))
                } else {
                    Ok(s)
                }
            }) {
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                if s.write_all(format!("{line}\n").as_bytes()).is_ok() {
                    let mut out = String::new();
                    if BufReader::new(&s).read_line(&mut out).is_ok() && !out.is_empty() {
                        return out.trim().to_owned();
                    }
                }
            }
            assert!(Instant::now() < dl, "client {i} timed out on {line}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn admin_retry(&self, i: usize, line: &str) -> String {
        let dl = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(mut s) = TcpStream::connect(("127.0.0.1", self.admins[i]))
                && s.local_addr().ok() != s.peer_addr().ok()
            {
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                if s.write_all(format!("AUTH {TOKEN}\n{line}\n").as_bytes()).is_ok() {
                    let mut r = BufReader::new(&s);
                    let (mut auth, mut out) = (String::new(), String::new());
                    if r.read_line(&mut auth).is_ok()
                        && auth.trim() == "OK"
                        && r.read_line(&mut out).is_ok()
                        && !out.is_empty()
                        && !out.starts_with("ERR")
                    {
                        return out.trim().to_owned();
                    }
                }
            }
            assert!(Instant::now() < dl, "admin {i} timed out on {line}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for MgCluster {
    fn drop(&mut self) {
        self.kill_all();
    }
}

#[test]
fn bootstrap_anti_amnesia_enforced() {
    let dir = TempDir::new("amnesia");
    let (ports, _locks) = common::reserve_ports(2);
    let members = format!("0=127.0.0.1:{}", ports[0]);
    let client = format!("127.0.0.1:{}", ports[1]);
    let data = dir.0.to_str().unwrap();

    struct ChildGuard(Option<Child>);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut c) = self.0.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    // 1. Empty directory without --bootstrap must fail with exit code 2.
    let out = Command::new(env!("CARGO_BIN_EXE_kv-tokio"))
        .args(["--id", "0", "--members", &members, "--client", &client, "--data", data])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--bootstrap"), "expected --bootstrap diagnostic, got: {stderr}");

    // 2. Fresh genesis with --bootstrap starts cleanly and accepts writes.
    let child = ChildGuard(Some(
        Command::new(env!("CARGO_BIN_EXE_kv-tokio"))
            .args(["--id", "0", "--members", &members, "--client", &client, "--data", data, "--bootstrap"])
            .spawn()
            .unwrap(),
    ));
    let dl = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(mut s) = TcpStream::connect(("127.0.0.1", ports[1]))
            && s.local_addr().ok() != s.peer_addr().ok()
        {
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            if s.write_all(b"PUT boot ok\n").is_ok() {
                let mut reply = String::new();
                if BufReader::new(&s).read_line(&mut reply).is_ok() && reply.trim() == "OK" {
                    break;
                }
            }
        }
        assert!(Instant::now() < dl, "bootstrap node failed to answer");
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(child);

    // 3. Re-running with --bootstrap on a non-empty directory must fail with exit code 2.
    let again = Command::new(env!("CARGO_BIN_EXE_kv-tokio"))
        .args(["--id", "0", "--members", &members, "--client", &client, "--data", data, "--bootstrap"])
        .output()
        .unwrap();
    assert_eq!(again.status.code(), Some(2));
    let again_err = String::from_utf8_lossy(&again.stderr);
    assert!(again_err.contains("refusing --bootstrap"), "unexpected stderr: {again_err}");
}

#[test]
fn multi_group_admin_isolation_split_merge_and_restart() {
    let mut c = MgCluster::start(3, 2, 2);

    // Wait until both initial groups are ready.
    assert_eq!(c.client_retry(0, "@1 PUT k1 v1"), "OK");
    assert_eq!(c.client_retry(1, "@2 PUT k2 v2"), "OK");
    assert_eq!(c.client_retry(2, "@1 GET k1"), "VALUE v1");
    assert_eq!(c.client_retry(2, "@2 STALE k2"), "VALUE v2");
    assert!(c.client_retry(0, "STATS").starts_with("SHARD "));

    // Public client listener must reject admin commands.
    let client_split = c.client_once(0, "SPLIT 1 3 m 0,1,2");
    assert!(client_split.contains("disabled"), "{client_split}");
    let client_reconf = c.client_once(0, "RECONFIGURE 0,1,2");
    assert!(client_reconf.contains("disabled"), "{client_reconf}");

    // Admin listener requires valid AUTH and revokes auth on failed re-auth.
    let mut adm = TcpStream::connect(("127.0.0.1", c.admins[0])).unwrap();
    adm.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    adm.write_all(
        format!("SPLIT 1 3 m 0,1,2\nAUTH wrong\nAUTH {TOKEN}\nAUTH wrong\nRECONFIGURE 0,1,2\n").as_bytes(),
    )
    .unwrap();
    let mut r = BufReader::new(&adm);
    let mut lines = Vec::new();
    for _ in 0..5 {
        let mut s = String::new();
        r.read_line(&mut s).unwrap();
        lines.push(s.trim().to_owned());
    }
    assert!(lines[0].contains("unauthorized"), "{lines:?}");
    assert_eq!(lines[1], "ERR unauthorized");
    assert_eq!(lines[2], "OK");
    assert_eq!(lines[3], "ERR unauthorized");
    assert!(lines[4].contains("unauthorized"), "{lines:?}");

    // Replicated split on group 1 at key "m", followed by scoped writes on both sides and merge.
    assert_eq!(c.admin_retry(0, "SPLIT 1 3 m 0,1,2"), "OK");
    assert_eq!(c.client_retry(0, "@1 PUT a va"), "OK");
    assert_eq!(c.client_retry(1, "@3 PUT z vz"), "OK");
    assert_eq!(c.client_retry(2, "@1 PUT a2 va2"), "OK");
    assert_eq!(c.client_retry(0, "@3 PUT z2 vz2"), "OK");
    assert_eq!(c.client_retry(1, "@1 GET a2"), "VALUE va2");
    assert_eq!(c.client_retry(2, "@3 GET z2"), "VALUE vz2");

    // H2: while unbounded group 2 overlaps split groups 1/3, unscoped PUT/GET must fail loudly.
    let ambig_put = c.client_once(0, "PUT ambig v");
    assert!(
        ambig_put.starts_with("ERR ambiguous key route"),
        "expected ambiguous route error on PUT, got: {ambig_put}"
    );
    let ambig_get = c.client_once(0, "GET a2");
    assert!(
        ambig_get.starts_with("ERR ambiguous key route"),
        "expected ambiguous route error on GET, got: {ambig_get}"
    );

    assert_eq!(c.admin_retry(0, "MERGE 3 1"), "OK");
    assert_eq!(c.client_retry(0, "@1 GET z"), "VALUE vz");
    assert_eq!(c.client_retry(1, "@1 GET z2"), "VALUE vz2");

    // Restart all replicas without --bootstrap and verify durable recovery.
    c.kill_all();
    for i in 0..3 {
        c.spawn_node(i, 2, 2, false);
    }
    assert_eq!(c.client_retry(0, "@1 GET k1"), "VALUE v1");
    assert_eq!(c.client_retry(1, "@2 GET k2"), "VALUE v2");
    assert_eq!(c.client_retry(2, "@1 GET z2"), "VALUE vz2");
}

#[test]
fn multi_group_multisplit_range_guards_and_follower_merge_retirement() {
    let mut c = MgCluster::start(3, 2, 1);

    assert_eq!(c.client_retry(0, "@1 PUT a va"), "OK");
    assert_eq!(c.admin_retry(0, "SPLIT 1 3 m 0,1,2"), "OK");
    assert_eq!(c.client_retry(1, "@3 PUT n vn"), "OK");
    assert_eq!(c.admin_retry(0, "SPLIT 3 4 z 0,1,2"), "OK");
    assert_eq!(c.client_retry(2, "@4 PUT z vz"), "OK");

    // H2: unscoped PUT/GET route unambiguously across split ranges.
    assert_eq!(c.client_retry(0, "PUT b vb"), "OK");
    assert_eq!(c.client_retry(1, "PUT o vo"), "OK");
    assert_eq!(c.client_retry(2, "PUT zz vzz"), "OK");
    assert_eq!(c.client_retry(2, "GET b"), "VALUE vb");
    assert_eq!(c.client_retry(0, "GET o"), "VALUE vo");
    assert_eq!(c.client_retry(1, "GET zz"), "VALUE vzz");

    // Opus H2: out-of-range read returns ERR instead of NONE.
    let bad_read = c.client_once(0, "@1 GET z");
    assert!(bad_read.starts_with("ERR "), "expected ERR for out-of-range read, got: {bad_read}");

    // Merge 3 (["m", "z")) back into 1 (["", "m")) -> 1 owns ["", "z"), 4 keeps ["z", None).
    assert_eq!(c.admin_retry(0, "MERGE 3 1"), "OK");
    assert_eq!(c.client_retry(0, "@1 GET n"), "VALUE vn");
    assert_eq!(c.client_retry(1, "@1 PUT n2 vn2"), "OK");
    assert_eq!(c.client_retry(2, "@4 GET z"), "VALUE vz");

    // H2: unscoped PUT/GET remain unambiguous after MERGE.
    assert_eq!(c.client_retry(2, "PUT o2 vo2"), "OK");
    assert_eq!(c.client_retry(0, "GET o2"), "VALUE vo2");
    assert_eq!(c.client_retry(1, "GET b"), "VALUE vb");
    assert_eq!(c.client_retry(0, "GET zz"), "VALUE vzz");

    // H6: group 1 must still reject writes >= "z" (surviving sibling group 4 owns ["z", None)).
    let bad_write = c.client_once(0, "@1 PUT zz bad");
    assert!(bad_write.starts_with("ERR "), "expected ERR for >= z write on group 1, got: {bad_write}");

    // C4: follower nodes (1 and 2) must also have retired & tombstoned merged source group 3.
    let dl = Instant::now() + Duration::from_secs(10);
    for node in 0..3 {
        loop {
            let resp = c.client_any_retry(node, "@3 GET n");
            if resp.starts_with("ERR ") {
                break;
            }
            assert!(Instant::now() < dl, "node {node} still serves retired group 3: {resp}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    c.kill_all();
    for i in 0..3 {
        c.spawn_node(i, 2, 1, false);
    }
    assert_eq!(c.client_retry(0, "@1 GET n2"), "VALUE vn2");
    assert_eq!(c.client_retry(1, "@4 GET z"), "VALUE vz");
    let after_restart = c.client_any_retry(2, "@3 GET n");
    assert!(after_restart.starts_with("ERR "), "retired group 3 resurrected: {after_restart}");
}
