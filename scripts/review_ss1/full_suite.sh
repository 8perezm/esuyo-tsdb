#!/bin/bash
# review_ss1 full suite on dev-02 in a suite slot. Usage: full_suite.sh <tag>
set -u
TAG=${1:-1}
B=~/bench
WD=$B/wt-review-ss1-srv
LOG=$WD/full-$TAG.log
CONS=$WD/full-$TAG.console
cd "$WD" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
unset CARGO_TARGET_DIR
# Acquire a suite slot (at most two full suites across all workers).
SLOT=0
for N in 1 2; do
  exec 9>"$B/suite-slot-$N.lock"
  if flock -n 9; then SLOT=$N; break; fi
done
if [ "$SLOT" -eq 0 ]; then
  echo "suite $TAG waiting for a free slot at $(date -u)" > "$CONS"
  for N in 1 2; do
    exec 9>"$B/suite-slot-$N.lock"
    if flock -w 5400 9; then SLOT=$N; break; fi
  done
fi
if [ "$SLOT" -eq 0 ]; then
  echo "NO SLOT ACQUIRED for suite $TAG" >> "$CONS"; exit 2
fi
echo "SUITE $TAG slot=$SLOT start=$(date -u)" | tee "$CONS"
flock -s -w 3600 "$B/bench.lock" timeout 5400 cargo test --all-features --no-fail-fast \
  > "$LOG" 2>&1
RC=$?
echo "SUITE $TAG rc=$RC end=$(date -u)" | tee -a "$CONS"
echo "=== real result lines ===" >> "$CONS"
grep -hE '^test result:|running [0-9]+ tests|FAILED|panicked at|error: test failed' "$LOG" \
  | tail -60 >> "$CONS"
echo "=== totals ===" >> "$CONS"
awk '/^test result:/{p+=$4; f+=$6; i+=$8} END{print "passed="p" failed="f" ignored="i}' "$LOG" >> "$CONS"
grep -c '^test result:' "$LOG" | awk '{print "binaries_with_results="$1}' >> "$CONS"
exit $RC
