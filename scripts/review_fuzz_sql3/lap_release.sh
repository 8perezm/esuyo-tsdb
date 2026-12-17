#!/bin/bash
cd "$HOME/bench/wt-review-fuzz-sql3/src" || exit 1
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/wt-review-fuzz-sql3-target
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 \
  cargo build --release --locked --bin esuyo-server > "$HOME/bench/wt-review-fuzz-sql3/relbuild.log" 2>&1
rc=$?
echo "BUILD_RC=$rc"
tail -6 "$HOME/bench/wt-review-fuzz-sql3/relbuild.log"
ls -l /dev/shm/wt-review-fuzz-sql3-target/release/esuyo-server 2>&1
