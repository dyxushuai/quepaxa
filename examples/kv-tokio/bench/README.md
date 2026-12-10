# bench

## Overview
Benchmarking harnesses and evaluation scripts for `kv-tokio` (QuePaxa), comparing against `openraft-kv` and `etcd` across LAN, symmetric WAN, 5-region emulated WAN, multi-group quantitative redlines, and SOSP'23 paper (§7) evaluations.

## Interface
- `compare-lan-wan.sh`: `[--smoke] [lan|wan ...]` driven by `SYSTEMS`, `NODES`, `SECS`, `LAN_RATE`, `WAN_RATE`, `MIXED_RATE`, `WAN_RTT_MS`, `WAN_LOSS_PCT`, `CONNS`, `SIZE`, `DATA_TMPFS`, `NODE_CPUS`, `GEN_CPUS`, `RESULTS_DIR`, and `OPENRAFT_*` `[compare-lan-wan.sh]`.
- `multi-redlines.sh`: `[--smoke]` running `multi-bench` for `idle-groups`, `wal-scaling`, and `snapshot-isolation` with `RESULTS_DIR`, `DATA_ROOT`, `IDLE_GROUPS`, `IDLE_SHARDS`, `WAL_GROUPS`, `WAL_SHARDS`, `SNAP_MB`, `RATE`, `SECS`, and `IO_URING` `[multi-redlines.sh]`.
- `paper-eval.sh`: `[--smoke] <fig6-lan|fig7|fig6-wan|fig8|fig9|fig10>...` driven by `OUT`, `LOCK`, `REPEATS`, `LEADER_CPUS`, `FOLLOWER_CPUS`, `BENCH_CPUS`, `PORT`, `LAN_RATES`, `LAN_SECS`, `RAMP_SECS`, `SIZES`, `WAN_RATES`, `FIG8_RATES`, `FIG8_SECS`, `ADVERSARY_*`, `FIG9_*`, `LADDER_*`, and `SNAPSHOT_EVERY` `[paper-eval.sh]`.
- `paper-summarize.sh`: `<results dir>` formatter turning `fig6-lan-*`, `fig7-*`, `fig6-wan-*`, `fig8-*`, `fig9-*`, and `fig10-*` outputs into Markdown tables `[paper-summarize.sh]`.
- etcd: [./etcd/README.md](./etcd/README.md) - Containerized LAN (`run.sh`) and 5-region WAN (`wan.sh`) comparison harness against `etcd` and `openraft-kv`.
- openraft: [./openraft/README.md](./openraft/README.md) - Standalone `openraft-kv` Rust/Docker baseline crate.

## Invariants
- `paper-eval.sh` acquires the shared host `flock` (`LOCK`, defaulting to `<main_checkout>/target/ops/bench.lock`) per figure from build through final run, and `fig7` defines `sustained` as `>= 97%` offered rate, `0` errors/unanswered/missed, and `p50 <= 5.8 ms` `[paper-eval.sh:sustained]`.
- `compare-lan-wan.sh` requires `NODES` to be `3` or `5` and applies symmetric `tc netem` delay (`WAN_RTT_MS / 2`) and packet loss (`WAN_LOSS_PCT`) per peer under `wan` `[compare-lan-wan.sh:shape_wan_links]`.
- `multi-redlines.sh` builds `--release --locked -p kv-tokio --bins` (adding `--features io-uring` on Linux when `IO_URING=on`) before running all three redlines `[multi-redlines.sh]`.

## Side Effects
- Compiles release Rust binaries (`cargo build --release`) or Docker images (`qpx-bench:local`, `qpx-openraft:local`) and pulls the official `etcd` image `[multi-redlines.sh]`, `[compare-lan-wan.sh]`, `[paper-eval.sh:build]`.
- Spawns local cluster processes (`run-local.sh`, `multi-bench`) or Docker containers with privileged `tc netem` sidecars, writing raw logs, CSVs, and `summary.md` under `target/bench-*` or `OUT` (`~/.local/share/quepaxa-eval/paper-eval`) `[compare-lan-wan.sh]`, `[multi-redlines.sh]`, `[paper-eval.sh]`.

## Verification
- Run: `examples/kv-tokio/bench/multi-redlines.sh --smoke`
