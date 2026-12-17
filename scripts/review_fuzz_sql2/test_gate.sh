#!/bin/bash
set -o pipefail
cd "$HOME/bench/wt-review-fuzz-sql2-srv/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
GOT=0
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then echo "SUITE_SLOT=$N"; GOT=1; break; fi
done
if [ "$GOT" -eq 0 ]; then echo "NO_SUITE_SLOT"; exit 9; fi
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3600 \
  cargo test --all-features --no-fail-fast 2>&1 | tee "$HOME/bench/wt-review-fuzz-sql2-srv/fulltest.out" | tail -40
echo "TEST_RC=${PIPESTATUS[0]}"
grep -E "test result:|FAILED|failures:" "$HOME/bench/wt-review-fuzz-sql2-srv/fulltest.out" | tail -30
find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo CLEANED_TEST_EXES
