#!/usr/bin/env bash
# Runs multi-group quantitative redline benchmarks using `multi-bench`:
#   1. idle-groups:        1,024+ idle groups -> 0 timer wakeups and <1% CPU
#   2. wal-scaling:        32+ active groups sharing WalEngine -> fsync coalescing (>=5x) and shard scaling
#   3. snapshot-isolation: foreground p50/p99 latency with vs without concurrent neighbor bulk snapshots
#
# Usage: multi-redlines.sh [--smoke]
# Environment:
#   RESULTS_DIR   output directory (default target/bench-multi/<timestamp>)
#   IDLE_GROUPS   groups for idle-groups (default 1024; 128 in --smoke)
#   IDLE_SHARDS   shards for idle-groups (default 4; 2 in --smoke)
#   WAL_GROUPS    groups for wal-scaling (default 32)
#   WAL_SHARDS    comma-separated shard counts (default 1,2,4,8; 1,2 in --smoke)
#   SNAP_MB       neighbor snapshot size in MiB (default 8; 4 in --smoke)
#   RATE          foreground ops/sec for snapshot-isolation (default 2000; 500 in --smoke)
#   SECS          duration per stage in seconds (default 10; 2 in --smoke)
#   IO_URING      on|off (default on)
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)

smoke=0
for a in "$@"; do
  case $a in
    --smoke) smoke=1 ;;
    *) echo "unknown argument: $a" >&2; exit 2 ;;
  esac
done

if [ "$smoke" = 1 ]; then
  secs=${SECS:-2}
  idle_groups=${IDLE_GROUPS:-128}
  idle_shards=${IDLE_SHARDS:-2}
  wal_groups=${WAL_GROUPS:-32}
  wal_shards=${WAL_SHARDS:-1,2}
  snap_mb=${SNAP_MB:-4}
  rate=${RATE:-500}
else
  secs=${SECS:-10}
  idle_groups=${IDLE_GROUPS:-1024}
  idle_shards=${IDLE_SHARDS:-4}
  wal_groups=${WAL_GROUPS:-32}
  wal_shards=${WAL_SHARDS:-1,2,4,8}
  snap_mb=${SNAP_MB:-8}
  rate=${RATE:-2000}
fi
io_uring=${IO_URING:-on}

results=${RESULTS_DIR:-$root/target/bench-multi/$(date +%Y%m%d-%H%M%S)}
data_root=${DATA_ROOT:-$root/target/bench-multi/data}
mkdir -p "$results" "$data_root"

export PATH="$HOME/.cargo/bin:$PATH"
build_features=()
if [ "$io_uring" = on ] && [ "$(uname -s)" = Linux ]; then
  build_features=(--features io-uring)
fi
echo "Building kv-tokio + multi-bench (release${build_features[*]:+, ${build_features[*]}})..."
(cd "$root" && cargo build --release --locked -p kv-tokio --bins "${build_features[@]}")

bin="$root/target/release/multi-bench"

echo ""
echo "=== Redline 1: idle-groups (groups=$idle_groups shards=$idle_shards secs=$secs) ==="
"$bin" --mode idle-groups \
  --groups "$idle_groups" \
  --shards "$idle_shards" \
  --secs "$secs" \
  --io-uring "$io_uring" \
  --data "$data_root/idle" | tee "$results/idle-groups.txt"

echo ""
echo "=== Redline 2: wal-scaling (groups=$wal_groups shards=$wal_shards secs=$secs io-uring=$io_uring) ==="
"$bin" --mode wal-scaling \
  --groups "$wal_groups" \
  --shards "$wal_shards" \
  --secs "$secs" \
  --io-uring "$io_uring" \
  --data "$data_root/wal" | tee "$results/wal-scaling.txt"

echo ""
echo "=== Redline 3: snapshot-isolation (snap_mb=$snap_mb rate=$rate/s secs=$secs) ==="
"$bin" --mode snapshot-isolation \
  --snap-mb "$snap_mb" \
  --rate "$rate" \
  --secs "$secs" \
  --io-uring "$io_uring" \
  --data "$data_root/snap" | tee "$results/snapshot-isolation.txt"

{
  echo "# Multi-Group Quantitative Redlines (smoke=$smoke, io_uring=$io_uring)"
  echo ""
  echo "## 1. Idle Groups"
  cat "$results/idle-groups.txt"
  echo ""
  echo "## 2. WAL Scaling"
  cat "$results/wal-scaling.txt"
  echo ""
  echo "## 3. Snapshot Isolation"
  cat "$results/snapshot-isolation.txt"
} > "$results/summary.md"

echo ""
echo "Results written to $results/summary.md"
