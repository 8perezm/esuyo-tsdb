#!/bin/bash
# Dev-03 gates for review-snap2: clippy -D warnings + targeted x3.
set -x
export PATH=/home/agent/.local/bin:/home/agent/.cargo/bin:$PATH
export CC=/home/agent/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6
export CARGO_TARGET_DIR=/dev/shm/review-snap2-target
R=/home/agent/bench/wt-review-snap2-d3
rm -rf "$CARGO_TARGET_DIR"
cd "$R/src"

flock -s -w 3600 ~/bench/bench.lock timeout 1200 \
  cargo clippy --all-features --all-targets -- -D warnings > "$R/clippy.log" 2>&1
echo CLIPPY_RC=$? >> "$R/gates.log"

for I in 1 2 3; do
  echo "=== ITER $I ===" >> "$R/gates.log"
  flock -s -w 3600 ~/bench/bench.lock timeout 900 \
    cargo test --all-features --lib repl::raft >> "$R/gates.log" 2>&1
  echo "LIB_RAFT_$I_RC=$?" >> "$R/gates.log"
  flock -s -w 3600 ~/bench/bench.lock timeout 900 \
    cargo test --all-features --lib repl::snapshot >> "$R/gates.log" 2>&1
  echo "LIB_SNAP_$I_RC=$?" >> "$R/gates.log"
  for T in raft_snapshot_stream raft_membership upgrade_compat raft_cluster raft_restart; do
    flock -s -w 3600 ~/bench/bench.lock timeout 900 \
      cargo test --all-features --test "$T" >> "$R/gates.log" 2>&1
    echo "${T}_${I}_RC=$?" >> "$R/gates.log"
  done
done
echo GATES_DONE >> "$R/gates.log"
