#!/bin/bash
# Gates for review round 7 (server, suite slot for the full suite).
set -u
export HOME=/home/miguel
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-fuzz-sql6-srv/target"
W="$HOME/bench/wt-review-fuzz-sql6-srv"
L="$HOME/bench/bench.lock"
cd "$W/src" || exit 1
clean_tests () {
  find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
}

echo "=== FMT ==="; date -u
flock -s -w 3600 "$L" timeout 300 cargo fmt --check > "$W/gate-fmt.log" 2>&1
echo "FMT_RC=$?"

echo "=== CLIPPY ==="; date -u
flock -s -w 3600 "$L" timeout 1800 cargo clippy --all-features --all-targets -- -D warnings > "$W/gate-clippy.log" 2>&1
echo "CLIPPY_RC=$?"; tail -5 "$W/gate-clippy.log"

echo "=== FUZZ_REGRESSIONS ==="; date -u
flock -s -w 3600 "$L" timeout 900 cargo test --all-features --test fuzz_regressions > "$W/gate-fuzz.log" 2>&1
echo "FUZZ_RC=$?"; tail -6 "$W/gate-fuzz.log"
clean_tests

for i in 1 2 3; do
  echo "=== TARGETED RUN $i ==="; date -u
  flock -s -w 3600 "$L" timeout 900 cargo test --all-features --test n5_literals --test sql_engine --test fuzz_regressions > "$W/gate-target-$i.log" 2>&1
  echo "TARGET_$i RC=$?"; grep -E "^test result:" "$W/gate-target-$i.log"
  clean_tests
done

echo "=== FULL SUITE ==="; date -u
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then echo "SUITE_SLOT=$N"; break; fi
done
flock -s -w 3600 "$L" timeout 3600 cargo test --all-features --no-fail-fast > "$W/gate-full.log" 2>&1
echo "FULL_RC=$?"
grep -E "^test result:" "$W/gate-full.log" | tail -5
clean_tests
date -u
echo DONE_GATES
