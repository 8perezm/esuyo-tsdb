#!/bin/bash
# Full test suite on the shared server under a suite slot (leader rule).
set -u
B=$HOME/bench
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$B/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$B/wt-review-limits-batch2/target"
cd "$B/wt-review-limits-batch2/src"
echo "PRE_LOAD=$(cut -d' ' -f1-3 /proc/loadavg) PRE_DISK=$(df -h $B | tail -1)"

got=0
for n in 1 2; do
  exec 9>"$B/suite-slot-$n.lock"
  if flock -n 9; then echo "SUITE_SLOT=$n"; got=1; break; fi
done
if [ "$got" != 1 ]; then echo NO_SUITE_SLOT; exit 2; fi

timeout 5400 cargo test --all-features --no-fail-fast > "$B/lb8-full-suite.log" 2>&1
rc=$?
echo "FULL_SUITE_RC=$rc"
grep -E '^test result:|^error:' "$B/lb8-full-suite.log" | tail -25
find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
echo "TEST_EXECUTABLES_DELETED"
echo "POST_DISK=$(df -h $B | tail -1)"
exit $rc
