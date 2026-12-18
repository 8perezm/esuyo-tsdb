#!/bin/bash
# Two full suites on dev-02 in suite slots, final tree, real result lines.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
W=$HOME/bench/wt-review-tz9-srv
L=$W/log
mkdir -p "$L"
cd $W || exit 9
echo "UPTIME_START=$(uptime)"
for RUN in 1 2; do
  echo "=== FULL SUITE $RUN $(date -u) ==="
  # Take one of three suite slots.
  GOT=0
  for N in 1 2 3; do
    exec 9>$HOME/bench/suite-slot-$N.lock
    if flock -n 9; then GOT=$N; break; fi
    exec 9>&-
  done
  if [ $GOT -eq 0 ]; then
    echo "NO SLOT FREE; waiting on flock -w 5400"
    exec 9>$HOME/bench/suite-slot-3.lock
    flock -w 5400 9 || { echo "SLOT_WAIT_FAILED"; continue; }
    GOT=3
  fi
  echo "SLOT=$GOT"
  flock -s -w 3600 $HOME/bench/bench.lock timeout 3600 cargo test --all-features --no-fail-fast > "$L/full_$RUN.log" 2>&1
  RC=$?
  echo "FULL_${RUN}_RC=$RC"
  grep -E "^test result:|error: test failed|failures:" "$L/full_$RUN.log" | tail -20
  echo "BINARIES=$(grep -c '^test result:' "$L/full_$RUN.log")"
  # Release the suite slot.
  flock -u 9
  exec 9>&-
  # Rule: delete test executables after every test run.
  find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
done
echo "=== SUITES DONE $(date -u) ==="
