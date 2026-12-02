#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SPECS_DIR="$ROOT_DIR/specs"
EVERYSTATE_VERSION="v0.4.2"
EVERYSTATE_BIN="${EVERYSTATE_BIN:-$HOME/.cache/everystate/$EVERYSTATE_VERSION/everystate}"
TLA_VERSION="v1.7.4"
TLA_SHA256="936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
TLA_JAR="${TLA2TOOLS_JAR:-$HOME/.cache/tla2tools/tla2tools.jar}"
CHECKER="${CHECKER:-everystate}"
# Directory with the spec and cfg to check; trace validation uses a work dir.
CHECK_DIR="$SPECS_DIR"

detect_platform() {
  local os arch
  case "$(uname -s)" in
    Linux)  os="linux" ;;
    Darwin) os="darwin" ;;
    *)
      echo "ERROR: unsupported OS '$(uname -s)'" >&2
      exit 1
      ;;
  esac
  case "$(uname -m)" in
    x86_64|amd64)  arch="x64" ;;
    arm64|aarch64) arch="arm64" ;;
    *)
      echo "ERROR: unsupported architecture '$(uname -m)'" >&2
      exit 1
      ;;
  esac
  echo "${os}-${arch}"
}

expected_sha256() {
  case "$1" in
    darwin-arm64) echo "9e8be01eb94b926ee52e30db17c38bf9af74148e1fabb8dc97913e8500277937" ;;
    darwin-x64)   echo "e8737148b168b3a632cc63c4f12019c91d4413beab9110fdeeb4b3b49d19ed9f" ;;
    linux-arm64)  echo "f8b6caf3cf54a403d28b736fadc0c37669d2d464cdce6c264700e53ce0c823ca" ;;
    linux-x64)    echo "3235228424c786aff28896a7c96f3ffb3656394f67a0a0b563d59b0a5a0570a5" ;;
    *)
      echo "ERROR: no prebuilt everystate binary for platform '$1'" >&2
      exit 1
      ;;
  esac
}

verify_sha256() {
  local expected="$1"
  local file="$2"
  if command -v sha256sum >/dev/null 2>&1; then
    echo "$expected  $file" | sha256sum -c -
  elif command -v shasum >/dev/null 2>&1; then
    echo "$expected  $file" | shasum -a 256 -c -
  else
    echo "ERROR: neither sha256sum nor shasum found on PATH" >&2
    exit 1
  fi
}

ensure_everystate() {
  if [ -x "$EVERYSTATE_BIN" ]; then
    return
  fi
  local platform sha256 archive tmp_dir
  platform="$(detect_platform)"
  sha256="$(expected_sha256 "$platform")"
  archive="everystate-${platform}.tar.gz"
  tmp_dir="$(mktemp -d)"
  trap 'rm -rf "'"$tmp_dir"'"' EXIT

  mkdir -p "$(dirname "$EVERYSTATE_BIN")"
  echo "Downloading everystate ($EVERYSTATE_VERSION, $platform) to $EVERYSTATE_BIN..."
  curl -fsSL -o "$tmp_dir/$archive" \
    "https://github.com/mattzcarey/everystate/releases/download/$EVERYSTATE_VERSION/$archive"
  verify_sha256 "$sha256" "$tmp_dir/$archive"
  tar -xzf "$tmp_dir/$archive" -C "$tmp_dir"
  chmod +x "$tmp_dir/everystate"
  mv "$tmp_dir/everystate" "$EVERYSTATE_BIN"
  rm -rf "$tmp_dir"
  trap - EXIT
}

ensure_tlc() {
  if [ -f "$TLA_JAR" ]; then
    return
  fi
  mkdir -p "$(dirname "$TLA_JAR")"
  echo "Downloading tla2tools.jar ($TLA_VERSION) to $TLA_JAR..."
  curl -fsSL -o "$TLA_JAR" \
    "https://github.com/tlaplus/tlaplus/releases/download/$TLA_VERSION/tla2tools.jar"
  verify_sha256 "$TLA_SHA256" "$TLA_JAR"
}

run_checker() {
  local spec="$1"
  local cfg="$2"
  case "$CHECKER" in
    everystate)
      ensure_everystate
      "$EVERYSTATE_BIN" \
        -workers auto \
        -config "$CHECK_DIR/$cfg" \
        "$CHECK_DIR/$spec"
      ;;
    tlc)
      ensure_tlc
      java -XX:+UseParallelGC -cp "$TLA_JAR" tlc2.TLC \
        -workers auto -cleanup \
        -config "$CHECK_DIR/$cfg" \
        "$CHECK_DIR/$spec"
      ;;
    *)
      echo "ERROR: unsupported CHECKER='$CHECKER' (expected 'everystate' or 'tlc')" >&2
      exit 2
      ;;
  esac
}

expect_pass() {
  local spec="$1"
  local cfg="$2"
  echo "=== [PASS EXPECTED] $spec ($cfg) ==="
  run_checker "$spec" "$cfg"
}

expect_violation() {
  local spec="$1"
  local cfg="$2"
  local pattern="$3"
  echo "=== [VIOLATION EXPECTED: $pattern] $spec ($cfg) ==="
  local out
  set +e
  out="$(run_checker "$spec" "$cfg" 2>&1)"
  local rc=$?
  set -e
  if [ "$rc" -eq 0 ]; then
    echo "ERROR: expected $cfg to fail matching '$pattern', but $CHECKER passed!" >&2
    echo "$out" >&2
    exit 1
  fi
  if ! grep -q "$pattern" <<< "$out"; then
    echo "ERROR: $cfg failed (exit $rc), but output did not match '$pattern':" >&2
    echo "$out" >&2
    exit 1
  fi
  echo "OK: reproduced '$pattern' (exit $rc)"
}

# Checks the trace in $1 against AsyncWrite.tla with the cfg $2, and expects
# the spec to $3 it ("accept" or "reject"). On a wrong result, prints the
# event that the spec could not explain and keeps the checker output next to
# the trace.
check_trace() {
  local dir="$1"
  local cfg="$2"
  local expected="$3"
  local out result
  echo "=== [TRACE $expected EXPECTED] $dir ($cfg) ==="
  cp "$SPECS_DIR/AsyncWrite.tla" "$SPECS_DIR/AsyncWriteTrace.tla" "$SPECS_DIR/$cfg" "$dir/"
  set +e
  out="$(CHECK_DIR="$dir" run_checker "AsyncWriteTrace.tla" "$cfg" 2>&1)"
  set -e
  printf '%s\n' "$out" > "$dir/checker.out"
  if grep -q "Invariant TraceIncomplete is violated" <<< "$out"; then
    result="accept"
  elif grep -q "Deadlock reached" <<< "$out"; then
    result="reject"
  else
    result="error"
  fi
  if [ "$result" = "$expected" ]; then
    echo "OK: trace ${result}ed"
    return
  fi

  echo "ERROR: expected the spec to $expected the trace, but the result is: $result" >&2
  grep '^Error:' <<< "$out" | head -3 >&2
  if [ "$result" = "reject" ]; then
    # In the last state of the error trace, l is the first event the spec
    # can't explain.
    local l first
    l="$(grep -o '^/\\ l = [0-9]*' <<< "$out" | tail -1 | grep -o '[0-9]*$')"
    first="$(grep -n '^TraceLog == <<' "$dir/AsyncWriteTraceData.tla" | cut -d: -f1)"
    echo "The spec can't explain event $l (the events before it, then it):" >&2
    sed -n "$((first + l - 5)),$((first + l))p" "$dir/AsyncWriteTraceData.tla" >&2
  fi
  echo "Trace and full checker output: $dir" >&2
  exit 1
}

# Trace validation: record a trace of the real server in each scenario of
# tests/trace_validation_test.rs, and check that each is a behavior of
# AsyncWrite.tla (see AsyncWriteTrace.tla). Then check that known-bad traces
# are rejected, so a broken trace spec can't pass everything.
run_trace() {
  local work dir name cfg fixture
  work="$(mktemp -d)"
  echo "=== Recording traces (tests/trace_validation_test.rs) ==="
  (cd "$ROOT_DIR" && BLOBASAUR_TRACE_OUT="$work/recorded" \
    cargo test --locked --features trace-validation \
      --test trace_validation_test -- --nocapture)

  for dir in "$work"/recorded/*/; do
    dir="${dir%/}"
    name="$(basename "$dir")"
    case "$name" in
      # Failed batches drop acknowledged writes (#64); see the cfg.
      writer-outage) cfg="AsyncWriteTrace_LostWrites.cfg" ;;
      *) cfg="AsyncWriteTrace.cfg" ;;
    esac
    check_trace "$dir" "$cfg" accept
  done

  for fixture in "$SPECS_DIR"/trace-fixtures/*.tla; do
    dir="$work/fixtures/$(basename "$fixture" .tla)"
    mkdir -p "$dir"
    cp "$fixture" "$dir/AsyncWriteTraceData.tla"
    check_trace "$dir" "AsyncWriteTrace.cfg" reject
  done
  rm -rf "$work"
}

SUITE="${1:-all}"

run_async_write() {
  expect_pass "AsyncWrite.tla" "AsyncWrite.cfg"
}

run_async_barrier() {
  expect_pass "AsyncWrite.tla" "AsyncWrite_BarrierOnly.cfg"
}

run_async_hash() {
  expect_pass "AsyncWrite.tla" "AsyncWrite_Hash.cfg"
}

run_cluster_and_negatives() {
  # AsyncWrite negative checks
  expect_violation "AsyncWrite.tla" "AsyncWrite_Bug65.cfg" "Invariant Linearizable is violated"
  expect_violation "AsyncWrite.tla" "AsyncWrite_Bug64.cfg" "Invariant Linearizable is violated"
  expect_violation "AsyncWrite.tla" "AsyncWrite_BugKeyCountRollback.cfg" "Invariant KeyCountAccurate is violated"
  expect_violation "AsyncWrite.tla" "AsyncWrite_BugCleanupInflight.cfg" "Invariant Linearizable is violated"
  expect_violation "AsyncWrite.tla" "AsyncWrite_HashBugBarrier.cfg" "Invariant Linearizable is violated"

  # Cluster routing & Chitchat gossip (slot handoff, crashes, partitions, convergence)
  expect_pass      "ClusterGossip.tla" "ClusterGossip.cfg"
  expect_violation "ClusterGossip.tla" "ClusterGossip_Bug35.cfg" "Invariant NoOrphanedWrites is violated"
  expect_violation "ClusterGossip.tla" "ClusterGossip_BugPublishRace.cfg" "Temporal properties were violated"
}

case "$SUITE" in
  all)
    run_async_write
    run_async_barrier
    run_async_hash
    run_cluster_and_negatives
    run_trace
    ;;
  async-write)
    run_async_write
    ;;
  async-barrier)
    run_async_barrier
    ;;
  async-hash)
    run_async_hash
    ;;
  cluster-and-negatives)
    run_cluster_and_negatives
    ;;
  trace)
    run_trace
    ;;
  *)
    echo "Usage: $0 [all|async-write|async-barrier|async-hash|cluster-and-negatives|trace]" >&2
    exit 2
    ;;
esac

echo "TLA+ checks ($SUITE) succeeded."
