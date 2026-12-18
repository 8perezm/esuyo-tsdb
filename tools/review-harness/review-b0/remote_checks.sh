#!/bin/bash
# Cargo-side proofs on the split exec.rs tree (dev-02), flock-wrapped.
set -uo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd ~/bench/wt-review-b0-srv || exit 9
EV=~/bench/review-b0-evidence
mkdir -p "$EV"
run() {
  name="$1"; shift
  echo "=== $name : cargo $* ==="
  flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo "$@" > "$EV/$name.log" 2>&1
  rc=$?
  echo "$name rc=$rc  $(tail -1 "$EV/$name.log" | cut -c1-160)"
  echo "$rc" > "$EV/$name.rc"
}
run allfeat check --all-features --all-targets
run default check --all-targets
run nodefault check --no-default-features --all-targets
run nd_server check --no-default-features --features server --all-targets
run nd_pgclient check --no-default-features --features pg-client --all-targets
run nd_fault check --no-default-features --features fault-inject --all-targets
run nd_server_fault check --no-default-features --features server,fault-inject --all-targets
echo ALL_CHECKS_DONE
