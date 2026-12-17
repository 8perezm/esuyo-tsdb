#!/bin/bash
# Full suite gate with a suite slot (review-txdml5, server).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR=$HOME/bench/wt-review-txdml4-srv/target
cd $HOME/bench/wt-review-txdml4-srv/src || exit 2
SLOT=0
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then SLOT=$N; break; fi
done
if [ "$SLOT" -eq 0 ]; then echo NO_SUITE_SLOT; exit 3; fi
echo "SUITE_SLOT=$SLOT $(date -u)"
df -h "$HOME/bench" | tail -1
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo test --all-features --no-fail-fast > $HOME/bench/wt-review-txdml4-srv/full-suite.log 2>&1
echo "FULL_RC=$?"
grep -E "^test result:|^error|FAILED|panicked|failures:" $HOME/bench/wt-review-txdml4-srv/full-suite.log | tail -60
echo "PASS_TOTAL=$(grep -oE '[0-9]+ passed' $HOME/bench/wt-review-txdml4-srv/full-suite.log | awk '{s+=$1} END{print s}')"
echo "FAIL_TOTAL=$(grep -oE '[0-9]+ failed' $HOME/bench/wt-review-txdml4-srv/full-suite.log | awk '{s+=$1} END{print s}')"
echo "IGNORED_TOTAL=$(grep -oE '[0-9]+ ignored' $HOME/bench/wt-review-txdml4-srv/full-suite.log | awk '{s+=$1} END{print s}')"
exec 9>&-
find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
echo "FULL_DONE $(date -u)"
