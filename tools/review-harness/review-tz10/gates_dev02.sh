#!/bin/bash
# review-tz10 dev-02 gates: fmt, clippy -D, targeted x3 (incl. update_*),
# full suite x2 in suite slots.  Sequential: one cargo process at a time.
set -u
W=$HOME/bench/wt-review-tz10-srv
LOG=$W/log
mkdir -p "$LOG"
DONE=$LOG/gates.done
: > "$DONE"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
step() { echo "=== STEP $1 $(date -u) ===" >> "$DONE"; }
flock_cmd() { flock -s -w 3600 "$HOME/bench/bench.lock" timeout "$@"; }
cd "$W" || exit 9

step fmt
flock_s=$(date +%s)
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 600 cargo fmt --check > "$LOG/fmt.log" 2>&1
echo "FMT_RC=$? secs=$(($(date +%s)-flock_s))" >> "$DONE"

step clippy
flock_s=$(date +%s)
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo clippy --all-features --all-targets -- -D warnings > "$LOG/clippy.log" 2>&1
echo "CLIPPY_RC=$? secs=$(($(date +%s)-flock_s))" >> "$DONE"

step targeted_x3
TARGETS="--test sql_timezones --test tz6_fixes --test pg_protocol --test constraints --test transactions_pg --test roles --test update --test update_concurrency --test update_crash --test update_pgwire --test update_random --test update_replication --test update_vacuum --test update_bench"
for i in 1 2 3; do
  flock_s=$(date +%s)
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo test --all-features $TARGETS > "$LOG/targeted$i.log" 2>&1
  echo "TARGETED${i}_RC=$? secs=$(($(date +%s)-flock_s))" >> "$DONE"
  grep -h "test result:" "$LOG/targeted$i.log" >> "$DONE" 2>/dev/null
done

step suites_x2
acquire_slot() {
  local n
  for n in 1 2 3; do
    exec 9>"$HOME/bench/suite-slot-$n.lock"
    if flock -n 9; then echo "SLOT=$n" >> "$DONE"; return 0; fi
    exec 9>&-
  done
  echo "WAIT_SLOT $(date -u)" >> "$DONE"
  for n in 1 2 3; do
    exec 9>"$HOME/bench/suite-slot-$n.lock"
    if flock -w 5400 9; then echo "SLOT_WAITED=$n" >> "$DONE"; return 0; fi
    exec 9>&-
  done
  return 1
}
for i in 1 2; do
  acquire_slot || { echo "NO_SLOT_SUITE$i" >> "$DONE"; continue; }
  echo "SUITE${i}_START $(date -u) load=$(cut -d' ' -f1 /proc/loadavg)" >> "$DONE"
  flock_s=$(date +%s)
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3600 cargo test --all-features --no-fail-fast > "$LOG/suite$i.log" 2>&1
  echo "SUITE${i}_RC=$? secs=$(($(date +%s)-flock_s)) $(date -u)" >> "$DONE"
  grep -h "test result:" "$LOG/suite$i.log" | tail -3 >> "$DONE" 2>/dev/null
  flock -u 9; exec 9>&-
done
echo "GATES_ALL_DONE $(date -u)" >> "$DONE"
