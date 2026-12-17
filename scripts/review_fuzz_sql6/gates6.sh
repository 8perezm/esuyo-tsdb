#!/bin/bash
# Gates for the branch, on the server. Full suite takes one of two suite slots.
set -u
W="$HOME/bench/wt-review-fuzz-sql5-srv"
cd "$W/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$W/target"
L="$HOME/bench/bench.lock"
CLEAN() { find "$W/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null; }

date -u
echo "=== FMT CHECK ==="
flock -s -w 3600 "$L" timeout 600 cargo fmt --check; echo "FMT_RC=$?"
echo "=== CLIPPY ==="
flock -s -w 3600 "$L" timeout 1800 cargo clippy --all-features --all-targets -- -D warnings > "$W/clippy.log" 2>&1; echo "CLIPPY_RC=$?"; tail -n 12 "$W/clippy.log"
echo "=== FUZZ REGRESSIONS ==="
flock -s -w 3600 "$L" timeout 1800 cargo test --all-features --test fuzz_regressions > "$W/fuzzreg.log" 2>&1; echo "FUZZREG_RC=$?"; tail -n 8 "$W/fuzzreg.log"; CLEAN
echo "=== FULL SUITE ==="
for N in 1 2; do exec 9>"$HOME/bench/suite-slot-$N.lock"; flock -n 9 && { echo "SUITE_SLOT=$N"; break; }; done
flock -s -w 3600 "$L" timeout 3600 cargo test --all-features --no-fail-fast > "$W/fullsuite.log" 2>&1; echo "FULLSUITE_RC=$?"; tail -n 20 "$W/fullsuite.log"; CLEAN
exec 9>&-
date -u
echo DONE_GATES
