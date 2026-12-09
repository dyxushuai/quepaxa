//! End-to-end `SIGTERM` graceful shutdown verification for single-group and multi-group `kv-tokio` (K12).

#[cfg(unix)]
mod common;

#[cfg(unix)]
#[test]
fn sigterm_shuts_down_single_and_multi_group_nodes_promptly() {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpStream;
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};

    struct Guard {
        child: Option<Child>,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            if let Some(mut c) = self.child.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    struct TempDir(std::path::PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn wait_ready(guard: &mut Guard, client_port: u16) {
        let dl = Instant::now() + Duration::from_secs(10);
        while Instant::now() < dl {
            if let Some(child) = guard.child.as_mut()
                && let Some(status) = child.try_wait().unwrap()
            {
                panic!("node on client port {client_port} exited early with {status}");
            }
            if let Ok(s) = TcpStream::connect(("127.0.0.1", client_port))
                && s.local_addr().ok() != s.peer_addr().ok()
            {
                let mut s = s;
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                if s.write_all(b"STATS\n").is_ok() {
                    let mut line = String::new();
                    if BufReader::new(&s).read_line(&mut line).is_ok() && !line.is_empty() {
                        return;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        panic!("node on client port {client_port} did not become ready");
    }

    fn send_sigterm_and_wait(mut guard: Guard, label: &str) {
        let mut child = guard.child.take().expect("child present");
        let pid = child.id() as libc::pid_t;
        // SAFETY: `pid` is a live child process spawned by this test.
        let rc = unsafe { libc::kill(pid, libc::SIGTERM) };
        assert_eq!(rc, 0, "failed to send SIGTERM to {label}");
        let dl = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "{label} exited with non-zero status on SIGTERM: {status}");
                return;
            }
            if Instant::now() >= dl {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{label} deadlocked and failed to exit within 5s after SIGTERM");
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    let dir = TempDir(std::env::temp_dir().join(format!("kv-tokio-sigterm-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    let (ports, _locks) = common::reserve_ports(4);

    // 1. Single-group mode (`--shards 1 --bootstrap`).
    let mut single = Guard {
        child: Some(
            Command::new(env!("CARGO_BIN_EXE_kv-tokio"))
                .args([
                    "--id",
                    "0",
                    "--members",
                    &format!("0=127.0.0.1:{}", ports[0]),
                    "--client",
                    &format!("127.0.0.1:{}", ports[1]),
                    "--data",
                    dir.0.join("single").to_str().unwrap(),
                    "--bootstrap",
                ])
                .spawn()
                .unwrap(),
        ),
    };
    wait_ready(&mut single, ports[1]);
    send_sigterm_and_wait(single, "single-group kv-tokio");

    // 2. Multi-group mode (`--shards 2 --groups 2 --bootstrap`).
    let mut multi = Guard {
        child: Some(
            Command::new(env!("CARGO_BIN_EXE_kv-tokio"))
                .args([
                    "--id",
                    "0",
                    "--members",
                    &format!("0=127.0.0.1:{}", ports[2]),
                    "--client",
                    &format!("127.0.0.1:{}", ports[3]),
                    "--data",
                    dir.0.join("multi").to_str().unwrap(),
                    "--shards",
                    "2",
                    "--groups",
                    "2",
                    "--bootstrap",
                ])
                .spawn()
                .unwrap(),
        ),
    };
    wait_ready(&mut multi, ports[3]);
    send_sigterm_and_wait(multi, "multi-group kv-tokio");
}
