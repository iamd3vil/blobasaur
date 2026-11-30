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
        -config "$SPECS_DIR/$cfg" \
        "$SPECS_DIR/$spec"
      ;;
    tlc)
      ensure_tlc
      java -XX:+UseParallelGC -cp "$TLA_JAR" tlc2.TLC \
        -workers auto -cleanup \
        -config "$SPECS_DIR/$cfg" \
        "$SPECS_DIR/$spec"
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

SUITE="${1:-all}"

run_async_write() {
  expect_pass "AsyncWrite.tla" "AsyncWrite.cfg"
}

run_async_barrier() {
  expect_pass "AsyncWrite.tla" "AsyncWrite_BarrierOnly.cfg"
}

run_cluster_and_negatives() {
  # AsyncWrite negative checks
  expect_violation "AsyncWrite.tla" "AsyncWrite_Bug65.cfg" "Invariant Linearizable is violated"
  expect_violation "AsyncWrite.tla" "AsyncWrite_Bug64.cfg" "Invariant Linearizable is violated"
  expect_violation "AsyncWrite.tla" "AsyncWrite_BugKeyCountRollback.cfg" "Invariant KeyCountAccurate is violated"
  expect_violation "AsyncWrite.tla" "AsyncWrite_BugCleanupInflight.cfg" "Invariant Linearizable is violated"

  # Cluster routing & Chitchat gossip (slot handoff, crashes, partitions, convergence)
  expect_pass      "ClusterGossip.tla" "ClusterGossip.cfg"
  expect_violation "ClusterGossip.tla" "ClusterGossip_Bug35.cfg" "Invariant NoOrphanedWrites is violated"
  expect_violation "ClusterGossip.tla" "ClusterGossip_BugPublishRace.cfg" "Temporal properties were violated"
}

run_replication() {
  expect_pass "Replication.tla" "Replication.cfg"
  local bug
  for bug in UpsertKeepsLsn NoAutoincrement TrimIgnoresPins SkipTrimmedThroughCheck \
             NoReplidRotation CommitAfterCleanMarker VolatileStartupMarker ReplicaCursorNotAtomic; do
    expect_violation "Replication.tla" "Replication_Bug$bug.cfg" "Invariant CaughtUpMeansEqual is violated"
  done
}

run_failover() {
  expect_pass "Failover.tla" "Failover.cfg"
  expect_pass "Failover.tla" "Failover_Liveness.cfg"
  expect_violation "Failover.tla" "Failover_BugNoVoteBackoff.cfg" "Invariant WinnerReplacesCurrentOwner is violated"
  expect_violation "Failover.tla" "Failover_BugNoSlotEpochCheck.cfg" "Invariant WinnerReplacesCurrentOwner is violated"
  expect_violation "Failover.tla" "Failover_BugTableIgnoresEpoch.cfg" "Action property TableEpochsNeverDecrease is violated"
}

# Not in CI: about 40 minutes on 16 cores.
run_failover_large() {
  expect_pass "Failover.tla" "Failover_Large.cfg"
  expect_violation "Failover.tla" "Failover_BugVolatileVotes.cfg" "Invariant OneWinnerPerEpoch is violated"
}

case "$SUITE" in
  all)
    run_async_write
    run_async_barrier
    run_cluster_and_negatives
    run_replication
    run_failover
    ;;
  async-write)
    run_async_write
    ;;
  async-barrier)
    run_async_barrier
    ;;
  cluster-and-negatives)
    run_cluster_and_negatives
    ;;
  replication)
    run_replication
    ;;
  failover)
    run_failover
    ;;
  failover-large)
    run_failover_large
    ;;
  replication-large)
    expect_pass "Replication.tla" "Replication_Large.cfg"
    ;;
  *)
    echo "Usage: $0 [all|async-write|async-barrier|cluster-and-negatives|replication|replication-large|failover|failover-large]" >&2
    exit 2
    ;;
esac

echo "TLA+ checks ($SUITE) succeeded."
