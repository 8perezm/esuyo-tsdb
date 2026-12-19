#!/bin/bash
# Full suite on the SERVER with a suite slot + bench lock. Run via nohup.
ROOT="$HOME/bench/wt-review-roles9-srv"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$ROOT/target"
cd "$ROOT/src" || exit 99
exec 9>"$HOME/bench/suite-slot-2.lock"
flock -w 5400 9 || exit 98
echo "slot acquired $(date -u)" >&2
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 \
  cargo test --all-features --no-fail-fast > "$ROOT/fullsuite10.log" 2>&1
rc=$?
echo "$rc" > "$ROOT/fullsuite10.rc"
find "$ROOT/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo "done rc=$rc $(date -u)" >&2
exit $rc
