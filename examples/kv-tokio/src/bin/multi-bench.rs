//! Multi-group quantitative redline benchmark launcher (`idle-groups`, `wal-scaling`,
//! `snapshot-isolation`), delegating to the sibling `kv-tokio redline` subcommand.

use std::process::{Command, ExitCode};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let exe = std::env::current_exe().ok().map(|p| p.with_file_name("kv-tokio"));

    let status = match exe {
        Some(ref bin) if bin.exists() => Command::new(bin).arg("redline").args(&args).status(),
        _ => Command::new("cargo")
            .args(["run", "--release", "-p", "kv-tokio", "--features", "io-uring", "--", "redline"])
            .args(&args)
            .status(),
    };

    match status {
        Ok(s) if s.success() => ExitCode::SUCCESS,
        Ok(s) => ExitCode::from(s.code().unwrap_or(1) as u8),
        Err(e) => {
            eprintln!("multi-bench: failed to launch kv-tokio redline: {e}");
            ExitCode::FAILURE
        }
    }
}
