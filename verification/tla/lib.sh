# Shared by run.sh and traces.sh: fetches everystate / TLC (pinned, checksum verified) and runs them.
# Expects $root (the repository) to be set.
es_version=v0.4.6
tlc_version=v1.7.4
tlc_sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
tools=${CARGO_TARGET_DIR:-$root/target}/tla
everystate_bin=$tools/everystate-$es_version
jar=$tools/tla2tools-$tlc_version.jar

digest() {
  if command -v sha256sum >/dev/null; then
    sha256sum "$1"
  else
    shasum -a 256 "$1"
  fi
}

ensure_everystate() {
  if [[ -n ${EVERYSTATE_BIN:-} && -x ${EVERYSTATE_BIN:-} ]]; then
    everystate_bin=$EVERYSTATE_BIN
    return 0
  fi
  if [[ -x $everystate_bin ]]; then
    return 0
  fi
  local path_es
  if path_es=$(command -v everystate 2>/dev/null) && [[ -x $path_es ]]; then
    if "$path_es" --version 2>/dev/null | grep -qF "${es_version#v}" \
      || "$path_es" --help 2>&1 | grep -q -- "-lncheck"; then
      everystate_bin=$path_es
      return 0
    fi
  fi
  local os arch asset es_sha256 tmp
  os=$(uname -s)
  arch=$(uname -m)
  case "$os/$arch" in
    Linux/x86_64)
      asset=everystate-linux-x64.tar.gz
      es_sha256=aa98e9503c5f44e75746a0cbe6521a17f1f31537fef62820beb4550db4d12c9f
      ;;
    Linux/aarch64 | Linux/arm64)
      asset=everystate-linux-arm64.tar.gz
      es_sha256=e659464dd94eb3176a2406ade913e3ee70b04c70a509f089d884996189fb1534
      ;;
    Darwin/x86_64)
      asset=everystate-darwin-x64.tar.gz
      es_sha256=1f59512d078e848a1b706e5853e153270e7e1b594d8f54e2320dec29618bedac
      ;;
    Darwin/arm64 | Darwin/aarch64)
      asset=everystate-darwin-arm64.tar.gz
      es_sha256=2a2d6dbc216a694699d295b882d2448d16b4dcf11b97da4ed2f2d35c09991bc4
      ;;
    *)
      echo "unsupported platform for everystate: $os/$arch (set TLA_ENGINE=tlc)" >&2
      return 1
      ;;
  esac
  mkdir -p "$tools"
  tmp=$(mktemp -d "$tools/es.XXXXXX") || return 1
  curl -fsSL -o "$tmp/$asset" "https://github.com/mattzcarey/everystate/releases/download/$es_version/$asset" || {
    rm -rf "$tmp"
    return 1
  }
  if [[ "$(digest "$tmp/$asset" | cut -d' ' -f1)" != "$es_sha256" ]]; then
    echo "everystate archive checksum mismatch ($asset)" >&2
    rm -rf "$tmp"
    return 1
  fi
  tar -xzf "$tmp/$asset" -C "$tmp" || {
    rm -rf "$tmp"
    return 1
  }
  chmod +x "$tmp/everystate"
  mv -f "$tmp/everystate" "$everystate_bin"
  rm -rf "$tmp"
}

ensure_tlc() {
  if [[ -f $jar ]]; then
    return 0
  fi
  mkdir -p "$tools"
  local part
  part=$(mktemp "$tools/tla2tools.XXXXXX") || return 1
  curl -fsSL -o "$part" "https://github.com/tlaplus/tlaplus/releases/download/$tlc_version/tla2tools.jar" || {
    rm -f "$part"
    return 1
  }
  if [[ "$(digest "$part" | cut -d' ' -f1)" != "$tlc_sha256" ]]; then
    echo "tla2tools archive checksum mismatch ($tlc_version)" >&2
    rm -f "$part"
    return 1
  fi
  mv -f "$part" "$jar"
}

resolve_cfg_path() {
  local dir=$1 spec=$2 cfg="$1/$2.cfg"
  shift 2
  while [[ $# -gt 0 ]]; do
    if [[ $1 == -config && $# -ge 2 ]]; then
      if [[ $2 == /* ]]; then
        cfg=$2
      else
        cfg="$dir/$2"
      fi
      break
    fi
    shift
  done
  printf '%s\n' "$cfg"
}

# tlc <spec dir> <seconds> <spec> [mode args]: prints checker output and returns its status:
# 0 when an exhaustive check finished, 124 when the time ran out (no violation found in
# simulation), 12 for an invariant violation; anything else is a failure.
# TLA_ENGINE=auto (default) runs everystate (zero Java/Docker) on pure safety/simulation/trace
# models and routes liveness models (cfg containing PROPERTIES) to Java TLC (issue #20).
tlc() {
  local workers=${TLA_WORKERS:-auto}
  local engine=${TLA_ENGINE:-auto}
  if [[ $engine == auto ]]; then
    local cfg_path
    cfg_path=$(resolve_cfg_path "$1" "$3" "${@:4}")
    if [[ -f $cfg_path ]] && grep -qE '^[[:space:]]*PROPERTIES([[:space:]]|$)' "$cfg_path"; then
      if ensure_everystate >/dev/null 2>&1 && "$everystate_bin" --help 2>&1 | grep -q -- "-lncheck"; then
        engine=everystate
      else
        engine=tlc
      fi
    else
      engine=everystate
    fi
  fi

  case "$engine" in
    everystate)
      ensure_everystate || return 1
      (cd "$1" && timeout -k 10 "$2" "$everystate_bin" "${@:4}" -workers "$workers" -deadlock "$3.tla")
      return $?
      ;;
    tlc)
      ensure_tlc || return 1
      # A fresh state directory per run: TLC names its subdirectory by the time to the second,
      # so back-to-back runs sharing one collided and the second failed to start.
      local meta xmx args status
      meta=$(mktemp -d)
      xmx=${TLA_XMX:-6g}
      args=(-cp tla2tools.jar tlc2.TLC "${@:4}" -workers "$workers" -deadlock -metadir "$meta" "$3.tla")
      cp "$jar" "$1/tla2tools.jar"
      if command -v java >/dev/null; then
        (cd "$1" && timeout -k 10 "$2" java "-Xmx$xmx" -Xss8m -XX:+UseParallelGC "${args[@]}")
        status=$?
      else
        args=("-Xmx$xmx" -Xss8m -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC "${@:4}" -workers "$workers" -deadlock -metadir /tmp/tlc "$3.tla")
        # The time limit runs inside the container: killing the client would leave it running.
        docker run --rm --user "$(id -u):$(id -g)" --memory="${TLA_DOCKER_MEM:-8g}" --cpus="${TLA_DOCKER_CPUS:-4}" \
          -v "$1:/spec" -w /spec eclipse-temurin:21.0.4_7-jre timeout -k 10 "$2" java "${args[@]}"
        status=$?
      fi
      rm -f "$1/tla2tools.jar"
      rm -rf "${meta:?}"
      return $status
      ;;
    *)
      echo "unknown TLA_ENGINE: $engine (expected auto, everystate, or tlc)" >&2
      return 2
      ;;
  esac
}
