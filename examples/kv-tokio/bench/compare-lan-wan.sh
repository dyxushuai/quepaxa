#!/usr/bin/env bash
# Compares kv-tokio (QuePaxa), openraft-kv (Openraft), and etcd in containers under
# comparable LAN and symmetric 50ms RTT / 1% packet loss WAN conditions using `kv-bench --protocol etcd`.
#
# Usage: compare-lan-wan.sh [--smoke] [lan|wan ...]
# Environment:
#   SYSTEMS       space-separated systems (default "quepaxa openraft etcd"; also supports
#                 "quepaxa-auto", "openraft-tuned", "etcd-tuned")
#   NODES         3 or 5 (default 3)
#   SECS          duration per run in seconds (default 20; 5 in --smoke)
#   LAN_RATE      offered PUT/s for LAN steady load (default 5000; 1000 in --smoke)
#   WAN_RATE      offered PUT/s for 50ms/1% WAN steady load (default 2000; 500 in --smoke)
#   MIXED_RATE    offered 90%-GET/10%-PUT rate (default 10000; 1000 in --smoke)
#   WAN_RTT_MS    symmetric peer RTT in ms (default 50 -> 25ms each way)
#   WAN_LOSS_PCT  symmetric peer packet loss percent (default 1 -> 1% each way)
#   CONNS         gRPC connections for kv-bench (default 16)
#   SIZE          KV value payload size in bytes (default 17)
#   DATA_TMPFS    1 to mount /data on tmpfs, 0 for host disk (default 0)
#   RESULTS_DIR   output directory (default target/bench-compare/<timestamp>)
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$script_dir/../../.." && pwd)
here="$root/examples/kv-tokio/bench/etcd"

smoke=0
profiles=()
for a in "$@"; do
  case $a in
    --smoke) smoke=1 ;;
    lan | wan) profiles+=("$a") ;;
    *) echo "unknown argument: $a" >&2; exit 2 ;;
  esac
done
[ ${#profiles[@]} -gt 0 ] || profiles=(lan wan)

if [ "$smoke" = 1 ]; then
  secs=${SECS:-5}
  lan_rate=${LAN_RATE:-1000}
  wan_rate=${WAN_RATE:-500}
  mixed_rate=${MIXED_RATE:-1000}
else
  secs=${SECS:-20}
  lan_rate=${LAN_RATE:-5000}
  wan_rate=${WAN_RATE:-2000}
  mixed_rate=${MIXED_RATE:-10000}
fi

n=${NODES:-3}
case $n in
  3 | 5) ;;
  *) echo "NODES must be 3 or 5" >&2; exit 2 ;;
esac

wan_rtt_ms=${WAN_RTT_MS:-50}
wan_half_ms=$((wan_rtt_ms / 2))
wan_loss_pct=${WAN_LOSS_PCT:-1}
conns=${CONNS:-16}
size=${SIZE:-17}
data_tmpfs=${DATA_TMPFS:-0}
read -r -a systems <<< "${SYSTEMS:-quepaxa openraft etcd}"

openraft_hb=${OPENRAFT_HEARTBEAT_MS:-50}
openraft_emin=${OPENRAFT_ELECTION_MIN_MS:-150}
openraft_emax=${OPENRAFT_ELECTION_MAX_MS:-300}
openraft_tuned_hb=${OPENRAFT_TUNED_HEARTBEAT_MS:-20}
openraft_tuned_emin=${OPENRAFT_TUNED_ELECTION_MIN_MS:-60}
openraft_tuned_emax=${OPENRAFT_TUNED_ELECTION_MAX_MS:-100}

cpus_available=$(nproc)
use_cpuset=0
node_cpus=()
gen_cpus=""
if [ -n "${NODE_CPUS:-}" ] && [ -n "${GEN_CPUS:-}" ]; then
  read -r -a node_cpus <<< "$NODE_CPUS"
  gen_cpus="$GEN_CPUS"
  use_cpuset=1
elif [ "$n" = 3 ] && [ "$cpus_available" -ge 13 ]; then
  node_cpus=(0-2 3-5 6-8)
  gen_cpus="9-12"
  use_cpuset=1
elif [ "$n" = 5 ] && [ "$cpus_available" -ge 14 ]; then
  node_cpus=(0-1 2-3 4-5 6-7 8-9)
  gen_cpus="10-13"
  use_cpuset=1
fi
probe_cpus=${PROBE_CPUS:-$gen_cpus}

net=qpx-cmp
prefix=172.31.251
results=${RESULTS_DIR:-$root/target/bench-compare/$(date +%Y%m%d-%H%M%S)}
data=$root/target/bench-compare/data
mkdir -p "$results" "$data"

# shellcheck source-path=SCRIPTDIR source=etcd/lib.sh
source "$here/lib.sh"

nodes=()
ids=$(seq 0 $((n - 1)))

cleanup() {
  docker rm -f "${nodes[@]}" qpx-cmp-gen qpx-disk >/dev/null 2>&1 || true
  wipe_data 2>/dev/null || true
}
trap 'cleanup; docker network rm "$net" >/dev/null 2>&1 || true' EXIT

need_openraft=0
for s in "${systems[@]}"; do [[ $s == openraft* ]] && need_openraft=1; done
build_images
[ "$need_openraft" = 1 ] && build_openraft_image
docker network inspect "$net" >/dev/null 2>&1 || docker network create --subnet "$prefix.0/24" "$net" >/dev/null

{
  describe_host
  echo "systems: ${systems[*]}"
  echo "profiles: ${profiles[*]}"
  echo "nodes: $n, secs: $secs, lan_rate: $lan_rate/s, wan_rate: $wan_rate/s, mixed_rate: $mixed_rate/s"
  echo "wan_rtt_ms: $wan_rtt_ms (${wan_half_ms}ms one-way), wan_loss_pct: ${wan_loss_pct}% one-way"
  echo "size: ${size}B, conns: $conns, data_tmpfs: $data_tmpfs, smoke: $smoke"
} > "$results/env.txt"
cat "$results/env.txt"

cpuset_args() {
  local spec=${1:-}
  if [ "$use_cpuset" = 1 ] && [ -n "$spec" ]; then
    printf '%s\n' "--cpuset-cpus" "$spec"
  fi
}

data_mount() {
  if [ "$data_tmpfs" = 1 ]; then
    echo "--tmpfs /data"
  else
    echo "-v $data/n$1:/data"
  fi
}

member_list() {
  local i out=
  for i in $ids; do out+="${out:+,}$1$i=${2:-}$prefix.1$i:$3"; done
  echo "$out"
}

endpoint_list() {
  local i out=
  for i in $ids; do out+="${out:+,}$prefix.1$i:2379"; done
  echo "$out"
}

start_quepaxa() {
  local members i mount cpu_arg extra=("$@")
  members=$(member_list "" "" 7000)
  nodes=()
  for i in $ids; do nodes+=("qpx-cmp-n$i"); done
  for i in $ids; do
    read -r -a mount <<< "$(data_mount "$i")"
    cpu_arg=()
    if [ "$use_cpuset" = 1 ]; then cpu_arg=(--cpuset-cpus "${node_cpus[$i]}"); fi
    docker run -d --name "qpx-cmp-n$i" --network "$net" --ip "$prefix.1$i" "${cpu_arg[@]}" \
      "${mount[@]}" "$image" \
      kv-tokio --id "$i" --members "$members" --client 0.0.0.0:7100 --etcd 0.0.0.0:2379 --data /data \
      "${extra[@]}" >/dev/null
  done
  endpoints=$(endpoint_list)
}

start_openraft() {
  local members i mount cpu_arg
  members=$(member_list "" "" 7000)
  nodes=()
  for i in $ids; do nodes+=("qpx-cmp-n$i"); done
  for i in $ids; do
    read -r -a mount <<< "$(data_mount "$i")"
    cpu_arg=()
    if [ "$use_cpuset" = 1 ]; then cpu_arg=(--cpuset-cpus "${node_cpus[$i]}"); fi
    docker run -d --name "qpx-cmp-n$i" --network "$net" --ip "$prefix.1$i" "${cpu_arg[@]}" \
      "${mount[@]}" "$openraft_image" \
      openraft-kv --id "$i" --members "$members" --peer 0.0.0.0:7000 --etcd 0.0.0.0:2379 --data /data \
      --heartbeat-ms "$1" --election-min-ms "$2" --election-max-ms "$3" >/dev/null
  done
  endpoints=$(endpoint_list)
}

start_etcd() {
  local cluster i mount cpu_arg
  cluster=$(member_list n http:// 2380)
  nodes=()
  for i in $ids; do nodes+=("qpx-cmp-n$i"); done
  for i in $ids; do
    read -r -a mount <<< "$(data_mount "$i")"
    cpu_arg=()
    if [ "$use_cpuset" = 1 ]; then cpu_arg=(--cpuset-cpus "${node_cpus[$i]}"); fi
    docker run -d --name "qpx-cmp-n$i" --network "$net" --ip "$prefix.1$i" "${cpu_arg[@]}" \
      "${mount[@]}" "$etcd_image" \
      etcd --name "n$i" --data-dir /data \
      --listen-peer-urls http://0.0.0.0:2380 --initial-advertise-peer-urls "http://$prefix.1$i:2380" \
      --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls "http://$prefix.1$i:2379" \
      --initial-cluster "$cluster" --initial-cluster-state new \
      --heartbeat-interval "$1" --election-timeout "$2" >/dev/null
  done
  endpoints=$(endpoint_list)
}

start_system() {
  case $1 in
    quepaxa)        start_quepaxa ;;
    quepaxa-auto)   start_quepaxa --auto-batch ;;
    openraft)       start_openraft "$openraft_hb" "$openraft_emin" "$openraft_emax" ;;
    openraft-tuned) start_openraft "$openraft_tuned_hb" "$openraft_tuned_emin" "$openraft_tuned_emax" ;;
    etcd)           start_etcd 100 1000 ;;
    etcd-tuned)     start_etcd 10 100 ;;
    *) echo "unknown system: $1" >&2; exit 2 ;;
  esac
}

shape_wan_links() {
  local i j cmd
  for i in $ids; do
    cmd="tc qdisc add dev eth0 root handle 1: htb default 99 && tc class add dev eth0 parent 1: classid 1:99 htb rate 10gbit quantum 60000"
    for j in $ids; do
      [ "$i" = "$j" ] && continue
      cmd+=" && tc class add dev eth0 parent 1: classid 1:$((10 + j)) htb rate 10gbit quantum 60000"
      cmd+=" && tc qdisc add dev eth0 parent 1:$((10 + j)) handle $((10 + j)): netem delay ${wan_half_ms}ms loss ${wan_loss_pct}% rate 10gbit limit 100000"
      cmd+=" && tc filter add dev eth0 parent 1: protocol ip prio 1 u32 match ip dst $prefix.1$j/32 flowid 1:$((10 + j))"
    done
    sidecar "qpx-cmp-n$i" "$cmd"
  done
  local rtt
  rtt=$(sidecar "qpx-cmp-n0" "ping -c 5 -i 0.2 -q $prefix.11" | sed -n 's|.*= [0-9.]*/\([0-9.]*\)/.*|\1|p' || true)
  echo "  WAN shaped (${wan_half_ms}ms + ${wan_loss_pct}% each way); measured n0<->n1 RTT: ${rtt:-n/a}ms"
}

ready() {
  local system=$1 deadline=$((SECONDS + 90))
  if [[ $system == openraft* ]]; then
    until docker exec qpx-cmp-n0 openraft-kv ctl --endpoint "$prefix.10:7000" init >/dev/null 2>&1; do
      [ $SECONDS -lt $deadline ] || { echo "openraft init failed" >&2; exit 1; }
      sleep 1
    done
  fi
  until docker run --rm --network "$net" "$image" benchmark --endpoints="$endpoints" put --total 10 >/dev/null 2>&1; do
    [ $SECONDS -lt $deadline ] || { echo "cluster did not come up ($system)" >&2; exit 1; }
    sleep 1
  done
}

stop_cluster() {
  docker rm -f "${nodes[@]}" >/dev/null 2>&1 || true
  wipe_data
}

run_workload() {
  local tag=$1 rate=$2 gets=$3
  local out="$results/$tag.txt"
  local t0=$(($(date +%s%3N) + 3000))
  local cpu_arg=()
  if [ "$use_cpuset" = 1 ] && [ -n "$gen_cpus" ]; then cpu_arg=(--cpuset-cpus "$gen_cpus"); fi
  docker run --rm --name qpx-cmp-gen --network "$net" "${cpu_arg[@]}" -v "$results:/out" "$image" \
    kv-bench --protocol etcd --targets "$endpoints" --rate "$rate" --size "$size" \
    --gets "$gets" --secs "$secs" --conns "$conns" --start-at "$t0" \
    --seed 1 --samples "/out/$tag.csv" > "$out"
  head -1 "$out" | sed 's/^/    /'
}

extract_metric() {
  local file=$1 key=$2
  grep -oE "${key}=[^ ]+" "$file" | head -1 | cut -d= -f2-
}

for profile in "${profiles[@]}"; do
  echo ""
  echo "=== Profile: $profile ==="
  for system in "${systems[@]}"; do
    echo "  -> $system"
    start_system "$system"
    if [ "$profile" = "wan" ]; then
      shape_wan_links
    fi
    ready "$system"
    if [ "$profile" = "lan" ]; then
      run_workload "${profile}-${system}-steady" "$lan_rate" 0
    else
      run_workload "${profile}-${system}-steady" "$wan_rate" 0
    fi
    run_workload "${profile}-${system}-mixed" "$mixed_rate" 0.9
    stop_cluster
  done
done

summary="$results/summary.md"
{
  echo "# LAN & ${wan_rtt_ms}ms / ${wan_loss_pct}% WAN Comparison"
  echo ""
  echo "| Profile | Workload | System | Offered | Throughput | Errors | Unanswered | p50 | p90 | p99 | Max |"
  echo "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
  for profile in "${profiles[@]}"; do
    for wl in steady mixed; do
      for system in "${systems[@]}"; do
        f="$results/${profile}-${system}-${wl}.txt"
        [ -f "$f" ] || continue
        echo "| $profile | $wl | $system | $(extract_metric "$f" offered) | $(extract_metric "$f" throughput) | $(extract_metric "$f" errors) | $(extract_metric "$f" unanswered) | $(extract_metric "$f" p50) | $(extract_metric "$f" p90) | $(extract_metric "$f" p99) | $(extract_metric "$f" max) |"
      done
    done
  done
} > "$summary"

echo ""
cat "$summary"
echo ""
echo "Full outputs in $results"
