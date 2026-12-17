#!/bin/bash
B="$HOME/bench/wt-review-fuzz-sql3"
cd "$B/src" || exit 1
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/wt-review-fuzz-sql3-target
{
echo "===== TEST2 (laptop) ====="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 \
  cargo test --all-features --no-fail-fast > "$B/test2_lap.log" 2>&1
echo "TEST2_RC=$?"
grep -E '^test result:' "$B/test2_lap.log" | tail -3
grep -E 'FAILED|panicked|^failures:' "$B/test2_lap.log" | head -40
find /dev/shm/wt-review-fuzz-sql3-target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo TEST2_LAP_DONE
} > "$B/test2_lap.out" 2>&1
