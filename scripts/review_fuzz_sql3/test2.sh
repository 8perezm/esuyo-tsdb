#!/bin/bash
D="$HOME/bench/wt-review-fuzz-sql3-srv"
cd "$D/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
{
SLOT=
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then SLOT=$N; break; fi
done
echo "SUITE2_SLOT=$SLOT"
if [ -n "$SLOT" ]; then
  echo "===== TEST2 ====="
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo test --all-features --no-fail-fast > "$D/test2.log" 2>&1
  echo "TEST2_RC=$?"
  grep -E '^test result:' "$D/test2.log" | tail -3
  grep -E 'FAILED|panicked|^failures:' "$D/test2.log" | head -60
  find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
  exec 9>&-
  echo SLOT2_RELEASED
fi
echo TEST2_DONE
} > "$D/test2.out" 2>&1
