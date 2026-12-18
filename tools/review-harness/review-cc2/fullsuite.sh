#!/bin/bash
# review-cc2 full suites x2 on dev-02, suite slots 1-3, real counts.
set -u
ROOT="$HOME/bench/wt-review-cc2-srv"
SRC="$ROOT/src"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" \
  CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$SRC" || exit 2
for run in 1 2; do
  u=$(uptime | sed -E 's/.*load average: ([0-9.]+),.*/\1/')
  if ! awk -v u="$u" 'BEGIN { exit !(u < 40) }'; then
    echo "SUITE $run LOAD=$u abort" | tee -a "$ROOT/fullsuite-summary.log"; exit 2
  fi
  slot=0
  for N in 1 2 3; do
    exec 9>"$HOME/bench/suite-slot-$N.lock"
    if flock -n 9; then slot=$N; break; fi
    exec 9>&-
  done
  if [ "$slot" -eq 0 ]; then
    echo "SUITE $run no slot" | tee -a "$ROOT/fullsuite-summary.log"; exit 3
  fi
  echo "SUITE $run slot=$slot load=$u start=$(date -u +%FT%TZ)" | tee -a "$ROOT/fullsuite-summary.log"
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3600 cargo test --all-features --no-fail-fast \
    > "$ROOT/suite-$run.log" 2>&1
  rc=$?
  exec 9>&-
  ok=$(grep -h '^test result:' "$ROOT/suite-$run.log" | awk '{s+=$4} END{print s+0}')
  fail=$(grep -h '^test result: FAILED' "$ROOT/suite-$run.log" | awk '{s+=$6} END{print s+0}')
  ign=$(grep -h '^test result:' "$ROOT/suite-$run.log" | awk '{s+=$8} END{print s+0}')
  bins=$(grep -hc '^test result:' "$ROOT/suite-$run.log")
  flist=$(grep '^    ' "$ROOT/suite-$run.log" | grep -E '^    [a-zA-Z0-9_:]+$' | sort -u | tr '\n' ' ')
  echo "SUITE $run rc=$rc passed=$ok failed=$fail ignored=$ign binaries=$bins failures=$flist" \
    | tee -a "$ROOT/fullsuite-summary.log"
done
echo "FULLSUITES_DONE=1" | tee -a "$ROOT/fullsuite-summary.log"
