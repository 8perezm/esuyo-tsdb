#!/bin/bash
# review_ss1 gates (dev-03): fmt, clippy -D warnings, targeted x3.
set -u
B=~/bench
WD=$B/wt-review-ss1-d3
LOG=$WD/gates.log
cd "$WD" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 CARGO_TARGET_DIR=$HOME/bench/wt-review-ss1-d3/target
R(){ flock -s -w 3600 "$B/bench.lock" timeout 1500 cargo "$@" >> "$LOG" 2>&1; echo "$1_RC=$?" | tee -a "$LOG"; }
: > "$LOG"
echo "GATES start=$(date -u)" | tee -a "$LOG"
R fmt --check
R clippy --all-features --all-targets -- -D warnings
for n in 1 2 3; do
  echo "=== targeted round $n $(date -u) ===" | tee -a "$LOG"
  R test --all-features -p esuyo-tsdb --lib row_count
  R test --all-features -p esuyo-tsdb --test transactions_repl
  R test --all-features -p esuyo-tsdb --test update_replication
done
echo "=== real result lines ===" | tee -a "$LOG"
grep -hE '^test result:' "$LOG" | tail -40 | tee -a "$LOG"
echo "GATES end=$(date -u)" | tee -a "$LOG"
