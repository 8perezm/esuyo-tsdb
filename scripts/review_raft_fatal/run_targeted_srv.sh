#!/bin/bash
# Targeted tests x3 on the server, deleting test executables after each run.
set -u
cd "$HOME/bench/wt-review-raft-fatal-srv/src" || exit 2
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-raft-fatal-srv/target"
LOG="$HOME/bench/wt-review-raft-fatal-srv/logs/targeted.txt"
for r in 1 2 3; do
  echo "=== TARGETED ROUND $r $(date -u +%H:%M:%S)" >> "$LOG"
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo test --all-features \
    --test snapshot_two_phase --test raft_cluster --test replica_consistency \
    --test transactions_repl -- --test-threads=6 >> "$LOG" 2>&1
  echo "TARGETED_RC_$r=$?" >> "$LOG"
  find "$HOME/bench/wt-review-raft-fatal-srv/target/debug/build/esuyo-tsdb" \
    -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
done
echo "TARGETED_DONE $(date -u +%H:%M:%S)" >> "$LOG"
