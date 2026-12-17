#!/bin/bash
D="$HOME/bench/wt-review-fuzz-sql3-srv"
cd "$D/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
{
echo "===== FMT ====="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 600 cargo fmt --check > "$D/fmt.log" 2>&1
echo "FMT_RC=$?"
echo "===== CLIPPY ====="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo clippy --all-features --all-targets -- -D warnings > "$D/clippy.log" 2>&1
echo "CLIPPY_RC=$?"
tail -5 "$D/clippy.log"
# take one full-suite slot
SLOT=
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then SLOT=$N; break; fi
done
echo "SUITE_SLOT=$SLOT"
if [ -n "$SLOT" ]; then
  echo "===== TEST1 ====="
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo test --all-features --no-fail-fast > "$D/test1.log" 2>&1
  echo "TEST1_RC=$?"
  grep -E '^test result:' "$D/test1.log" | tail -5
  grep -E 'FAILED|panicked|^failures:' "$D/test1.log" | head -60
  tail -5 "$D/test1.log"
  find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
  exec 9>&-
  echo SLOT_RELEASED
fi
echo GATES_DONE
} > "$D/gates3.out" 2>&1
