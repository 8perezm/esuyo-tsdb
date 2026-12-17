#!/bin/bash
# Round-2 targeted gate runner (run on the Linux server).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR=$HOME/bench/wt-review-txdml3-srv/target
cd "$HOME/bench/wt-review-txdml3-srv" || exit 2
for t in "$@"; do
  for i in 1 2 3; do
    echo "=== $t run $i ==="
    out=$(flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1200 cargo test --all-features --test "$t" 2>&1)
    rc=$?
    echo "$out" | grep -E "test result:|running [0-9]+ test|^error|FAILED|panicked" | tail -8
    echo "RC_${t}_${i}=${rc}"
  done
done
echo "TARGETED_DONE"
