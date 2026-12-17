#!/bin/bash
# Full suite once on the server, waiting for a suite slot.
set -u
cd "$HOME/bench/wt-review-raft-fatal-srv/src" || exit 2
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-raft-fatal-srv/target"
LOG="$HOME/bench/wt-review-raft-fatal-srv/logs/fullsuite.txt"
GOT=0
t0=$(date +%s)
while [ "$GOT" -eq 0 ] && [ $(( $(date +%s) - t0 )) -lt 3000 ]; do
  for N in 1 2; do
    exec 9>"$HOME/bench/suite-slot-$N.lock"
    if flock -n 9; then GOT=$N; break; fi
  done
  if [ "$GOT" -eq 0 ]; then sleep 60; fi
done
echo "SUITE_SLOT=$GOT start=$(date -u +%H:%M:%S)" >> "$LOG"
if [ "$GOT" -eq 0 ]; then echo "NO_SLOT" >> "$LOG"; exit 3; fi
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 \
  cargo test --all-features --no-fail-fast -- --test-threads=6 >> "$LOG" 2>&1
echo "FULLSUITE_RC=$? end=$(date -u +%H:%M:%S)" >> "$LOG"
find "$HOME/bench/wt-review-raft-fatal-srv/target/debug/build/esuyo-tsdb" \
  -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
exec 9>&-
