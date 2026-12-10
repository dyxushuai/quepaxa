#!/usr/bin/env bash
set -euo pipefail

ROOT="$(git rev-parse --show-toplevel)"
DEFAULT_ENV_CC="${CC:-/usr/bin/gcc}"
DEFAULT_ENV_HOST_CC="${HOST_CC:-/usr/bin/gcc}"
CARGO_BIN_DIR="$HOME/.cargo/bin"

usage() {
  cat >&2 <<'EOF'
Usage:
  verify-cluster.sh launch [--mode single|multi] [--groups N] [--shards N]
  verify-cluster.sh doctor <run-dir>
  verify-cluster.sh cmd <run-dir> <node-idx> [--admin] [--record <artifact-name>] <line...>
  verify-cluster.sh restart <run-dir> <node-idx>
  verify-cluster.sh cleanup <run-dir>
EOF
  exit 2
}

is_kv_pid() {
  local pid="$1"
  [[ -n "$pid" && "$pid" =~ ^[0-9]+$ ]] || return 1
  kill -0 "$pid" 2>/dev/null || return 1
  local args
  args="$(ps -o args= -p "$pid" 2>/dev/null || true)"
  [[ "$args" == *"kv-tokio"* ]]
}

tcp_roundtrip() {
  local port="$1"
  local token="${2:-}"
  shift 2
  python3 - "$port" "$token" "$@" <<'PY'
import socket, sys

port = int(sys.argv[1])
token = sys.argv[2]
lines = sys.argv[3:]
with socket.create_connection(("127.0.0.1", port), timeout=5.0) as s:
    f = s.makefile("r", encoding="utf-8", errors="replace", newline="\n")
    if token:
        s.sendall(f"AUTH {token}\n".encode("utf-8"))
        auth_reply = f.readline().rstrip("\r\n")
        if auth_reply != "OK":
            print(f"AUTH failed: {auth_reply}", file=sys.stderr)
            sys.exit(1)
    for line in lines:
        s.sendall((line + "\n").encode("utf-8"))
        reply = f.readline()
        if not reply:
            print(f"EOF on command: {line}", file=sys.stderr)
            sys.exit(1)
        print(reply.rstrip("\r\n"))
PY
}

wait_node_ready() {
  local port="$1"
  local pid="$2"
  local i
  for i in $(seq 1 100); do
    if ! kill -0 "$pid" 2>/dev/null; then
      return 1
    fi
    if tcp_roundtrip "$port" "" "STATS" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

write_state_env() {
  local run_dir="$1"
  local tmp="$run_dir/state.env.tmp"
  cat >"$tmp" <<EOF
RUN_DIR='$RUN_DIR'
EVIDENCE_DIR='$EVIDENCE_DIR'
BIN_PATH='$BIN_PATH'
MODE='$MODE'
NUM_GROUPS='$NUM_GROUPS'
NUM_SHARDS='$NUM_SHARDS'
ADMIN_TOKEN='$ADMIN_TOKEN'
MEMBERS_ARG='$MEMBERS_ARG'
PEER_0='$PEER_0'
PEER_1='$PEER_1'
PEER_2='$PEER_2'
CLIENT_0='$CLIENT_0'
CLIENT_1='$CLIENT_1'
CLIENT_2='$CLIENT_2'
ADMIN_0='$ADMIN_0'
ADMIN_1='$ADMIN_1'
ADMIN_2='$ADMIN_2'
PID_0='$PID_0'
PID_1='$PID_1'
PID_2='$PID_2'
EOF
  mv "$tmp" "$run_dir/state.env"
}

spawn_one() {
  local idx="$1"
  local bootstrap="$2"
  local peer_var="PEER_$idx"
  local client_var="CLIENT_$idx"
  local admin_var="ADMIN_$idx"
  local args=(
    --id "$idx"
    --members "$MEMBERS_ARG"
    --client "127.0.0.1:${!client_var}"
    --admin-listen "127.0.0.1:${!admin_var}"
    --admin-token "$ADMIN_TOKEN"
    --data "$RUN_DIR/node-$idx"
  )
  if [[ "$bootstrap" == "1" ]]; then
    args+=(--bootstrap)
  fi
  if [[ "$MODE" == "multi" ]]; then
    args+=(--groups "$NUM_GROUPS" --shards "$NUM_SHARDS")
  fi
  nohup "$BIN_PATH" "${args[@]}" </dev/null >>"$RUN_DIR/node-$idx.log" 2>&1 &
  local pid=$!
  eval "PID_${idx}='$pid'"
}

cmd_cleanup() {
  local run_dir="${1:-}"
  [[ -n "$run_dir" ]] || usage
  if [[ -f "$run_dir/state.env" ]]; then
    # shellcheck disable=SC1090
    source "$run_dir/state.env"
    for idx in 0 1 2; do
      local pid_var="PID_$idx"
      local pid="${!pid_var:-}"
      if is_kv_pid "$pid"; then
        kill -TERM "$pid" 2>/dev/null || true
      fi
    done
    for _ in $(seq 1 50); do
      local alive=0
      for idx in 0 1 2; do
        local pid_var="PID_$idx"
        local pid="${!pid_var:-}"
        if is_kv_pid "$pid"; then
          alive=1
        fi
      done
      [[ "$alive" -eq 0 ]] && break
      sleep 0.1
    done
    for idx in 0 1 2; do
      local pid_var="PID_$idx"
      local pid="${!pid_var:-}"
      if is_kv_pid "$pid"; then
        kill -KILL "$pid" 2>/dev/null || true
      fi
    done
  fi
  rm -rf "$run_dir"
}

cmd_launch() {
  local MODE="single"
  local NUM_GROUPS="2"
  local NUM_SHARDS="2"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --mode) MODE="${2:-}"; shift 2 ;;
      --groups) NUM_GROUPS="${2:-}"; shift 2 ;;
      --shards) NUM_SHARDS="${2:-}"; shift 2 ;;
      *) usage ;;
    esac
  done
  [[ "$MODE" == "single" || "$MODE" == "multi" ]] || usage

  env CC="$DEFAULT_ENV_CC" HOST_CC="$DEFAULT_ENV_HOST_CC" PATH="$CARGO_BIN_DIR:$PATH" \
    cargo build --manifest-path "$ROOT/Cargo.toml" -p kv-tokio --bin kv-tokio >&2
  local BIN_PATH="$ROOT/target/debug/kv-tokio"
  [[ -x "$BIN_PATH" ]] || { echo "missing binary: $BIN_PATH" >&2; exit 1; }

  local RUN_ID
  RUN_ID="$(date +%Y%m%d-%H%M%S)-$$"
  local RUN_DIR="/tmp/quepaxa-verify-$RUN_ID"
  local EVIDENCE_DIR="/tmp/quepaxa-verify-evidence/$RUN_ID"
  local ADMIN_TOKEN="verify-admin-$RUN_ID"
  mkdir -p "$RUN_DIR" "$EVIDENCE_DIR"

  local ports
  ports="$(python3 - <<'PY'
import random, socket

ports = []
start = random.randint(20000, 30000)
socks = []
try:
    for offset in range(12000):
        p = 20000 + ((start - 20000 + offset) % 12000)
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.bind(("127.0.0.1", p))
            socks.append(s)
            ports.append(str(p))
            if len(ports) == 9:
                break
        except OSError:
            s.close()
finally:
    for s in socks:
        s.close()

if len(ports) != 9:
    raise SystemExit("could not reserve 9 free loopback ports")
print(" ".join(ports))
PY
)"
  read -r PEER_0 PEER_1 PEER_2 CLIENT_0 CLIENT_1 CLIENT_2 ADMIN_0 ADMIN_1 ADMIN_2 <<<"$ports"
  local MEMBERS_ARG="0=127.0.0.1:$PEER_0,1=127.0.0.1:$PEER_1,2=127.0.0.1:$PEER_2"
  local PID_0="" PID_1="" PID_2=""

  write_state_env "$RUN_DIR"
  for idx in 0 1 2; do
    spawn_one "$idx" 1
  done
  write_state_env "$RUN_DIR"

  for idx in 0 1 2; do
    local cvar="CLIENT_$idx" pvar="PID_$idx"
    if ! wait_node_ready "${!cvar}" "${!pvar}"; then
      echo "node $idx failed to become ready; log:" >&2
      cat "$RUN_DIR/node-$idx.log" >&2 || true
      cmd_cleanup "$RUN_DIR"
      exit 1
    fi
  done

  echo "RUN_DIR=$RUN_DIR"
  echo "EVIDENCE_DIR=$EVIDENCE_DIR"
}

cmd_doctor() {
  local run_dir="${1:-}"
  [[ -n "$run_dir" && -f "$run_dir/state.env" ]] || { echo "missing state.env in $run_dir" >&2; exit 1; }
  # shellcheck disable=SC1090
  source "$run_dir/state.env"
  for idx in 0 1 2; do
    local pvar="PID_$idx" cvar="CLIENT_$idx" avar="ADMIN_$idx"
    local pid="${!pvar}"
    is_kv_pid "$pid" || { echo "doctor: node $idx pid=$pid is not running" >&2; exit 1; }
    local stats
    stats="$(tcp_roundtrip "${!cvar}" "" "STATS")"
    [[ -n "$stats" ]] || { echo "doctor: node $idx STATS empty" >&2; exit 1; }
    local client_admin_reply
    client_admin_reply="$(tcp_roundtrip "${!cvar}" "" "LEADERS 0,1,2")"
    if [[ "$client_admin_reply" != ERR* ]]; then
      echo "doctor: node $idx allowed admin command on client port: $client_admin_reply" >&2
      exit 1
    fi
    local admin_stats
    admin_stats="$(tcp_roundtrip "${!avar}" "$ADMIN_TOKEN" "STATS")"
    [[ -n "$admin_stats" ]] || { echo "doctor: node $idx admin port failed" >&2; exit 1; }
    echo "node=$idx pid=$pid mode=$MODE stats=$stats admin_ok=true"
  done
}

cmd_cmd() {
  local run_dir="${1:-}"
  local node_idx="${2:-}"
  [[ -n "$run_dir" && -n "$node_idx" && -f "$run_dir/state.env" ]] || usage
  shift 2
  local use_admin=0
  local record=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --admin) use_admin=1; shift ;;
      --record) record="${2:-}"; shift 2 ;;
      --) shift; break ;;
      *) break ;;
    esac
  done
  [[ $# -ge 1 ]] || usage
  # shellcheck disable=SC1090
  source "$run_dir/state.env"
  local port token=""
  if [[ "$use_admin" -eq 1 ]]; then
    local avar="ADMIN_$node_idx"
    port="${!avar}"
    token="$ADMIN_TOKEN"
  else
    local cvar="CLIENT_$node_idx"
    port="${!cvar}"
  fi
  local out status=0
  out="$(tcp_roundtrip "$port" "$token" "$@")" || status=$?
  printf '%s\n' "$out"
  if [[ -n "$record" ]]; then
    mkdir -p "$EVIDENCE_DIR"
    {
      echo "timestamp=$(date -Is)"
      echo "node=$node_idx admin=$use_admin port=$port"
      printf 'command:'
      printf ' %q' "$@"
      printf '\nexit_code=%d\n--- stdout ---\n%s\n' "$status" "$out"
    } >"$EVIDENCE_DIR/$record"
  fi
  return "$status"
}

cmd_restart() {
  local run_dir="${1:-}"
  local idx="${2:-}"
  [[ -n "$run_dir" && -n "$idx" && -f "$run_dir/state.env" ]] || usage
  # shellcheck disable=SC1090
  source "$run_dir/state.env"
  local pvar="PID_$idx" cvar="CLIENT_$idx"
  local old_pid="${!pvar}"
  if is_kv_pid "$old_pid"; then
    kill -TERM "$old_pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
      is_kv_pid "$old_pid" || break
      sleep 0.1
    done
    if is_kv_pid "$old_pid"; then
      kill -KILL "$old_pid" 2>/dev/null || true
    fi
  fi
  spawn_one "$idx" 0
  write_state_env "$run_dir"
  wait_node_ready "${!cvar}" "${!pvar}"
}

sub="${1:-}"
shift || usage
case "$sub" in
  launch) cmd_launch "$@" ;;
  doctor) cmd_doctor "$@" ;;
  cmd) cmd_cmd "$@" ;;
  restart) cmd_restart "$@" ;;
  cleanup) cmd_cleanup "$@" ;;
  *) usage ;;
esac
