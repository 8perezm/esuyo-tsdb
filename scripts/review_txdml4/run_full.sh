#!/bin/bash
# Round-2 full-suite gate on the server, holding one of two suite slots.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR=$HOME/bench/wt-review-txdml3-srv/target
cd "$HOME/bench/wt-review-txdml3-srv" || exit 2

SLOT=0
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then SLOT=$N; break; fi
done
if [ "$SLOT" -eq 0 ]; then
  echo "NO_SUITE_SLOT_AVAILABLE"
  exit 3
fi
echo "SUITE_SLOT=$SLOT acquired"
df -h "$HOME/bench" | tail -1

out=$(flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo test --all-features --no-fail-fast 2>&1)
rc=$?
echo "$out" > "$HOME/bench/wt-review-txdml3-srv/full-suite.log"
echo "FULL_RC=$rc"
echo "$out" | grep -E "^test result:|running [0-9]+ test|^error|FAILED|panicked|failures:" | tail -120

# Release suite slot (close fd) and delete built test executables.
exec 9>&-
find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
echo "FULL_DONE rc=$rc"
exit "$rc"
