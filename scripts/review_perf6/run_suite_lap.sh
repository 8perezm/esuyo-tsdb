#!/bin/bash
cd "$HOME/bench/wt-review-perf6/src" || exit 1
export PATH="$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/review-perf6-target
LOG="$HOME/bench/wt-review-perf6/review-logs/suite-r1.log"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3600 \
  cargo test --all-features --no-fail-fast > "$LOG" 2>&1
echo "SUITE_R1_EXIT=$?" >> "$LOG"
touch "$HOME/bench/wt-review-perf6/review-logs/SUITE_R1_DONE"
