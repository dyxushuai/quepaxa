//! Ad-hoc debugging run:
//! `RUSTFLAGS="--cfg=quepaxa_model" cargo run --profile sim -p quepaxa-sim --example debug -- <preset> <nodes> <seed>`.
//! Presets: 0 calm, 1 hostile, 2 durability stress, 3 hostile with membership changes,
//! 4 calm with the last replica absent until heal (300 ms to catch up).
use std::process::ExitCode;

fn usage() {
    eprintln!(
        "usage: RUSTFLAGS=\"--cfg=quepaxa_model\" cargo run --profile sim -p quepaxa-sim --example debug -- <preset> <nodes> <seed>"
    );
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        usage();
        return ExitCode::SUCCESS;
    }
    if args.len() != 3 {
        usage();
        return ExitCode::from(2);
    }
    let Ok(preset) = args[0].parse::<u64>() else {
        eprintln!("invalid preset: {}", args[0]);
        return ExitCode::from(2);
    };
    let Ok(nodes) = args[1].parse::<usize>() else {
        eprintln!("invalid nodes: {}", args[1]);
        return ExitCode::from(2);
    };
    let Ok(seed) = args[2].parse::<u64>() else {
        eprintln!("invalid seed: {}", args[2]);
        return ExitCode::from(2);
    };
    if nodes == 0 {
        eprintln!("nodes must be >= 1");
        return ExitCode::from(2);
    }
    let cfg = match preset {
        0 => quepaxa_sim::SimConfig {
            drop: 0,
            dup: 0,
            partition: 0,
            crash: 0,
            ..quepaxa_sim::SimConfig::hostile(nodes, seed)
        },
        1 => quepaxa_sim::SimConfig::hostile(nodes, seed),
        3 => quepaxa_sim::SimConfig {
            spares: 2,
            reconfigure: 2,
            ..quepaxa_sim::SimConfig::hostile(nodes, seed)
        },
        4 => quepaxa_sim::SimConfig {
            drop: 0,
            dup: 0,
            partition: 0,
            crash: 0,
            absent: Some(nodes - 1),
            heal_budget_ms: 300,
            ..quepaxa_sim::SimConfig::hostile(nodes, seed)
        },
        _ => quepaxa_sim::SimConfig::durability_stress(nodes, seed),
    };
    match quepaxa_sim::Sim::new(cfg).run() {
        Ok(r) => {
            println!(
                "slots={} entries={} reads={} gap={}ms retained={} installs={}",
                r.slots, r.entries, r.reads, r.max_commit_gap_ms, r.max_retained_slots, r.snapshots_installed
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
