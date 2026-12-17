#!/bin/bash
set -o pipefail
cd "$HOME/bench/wt-review-fuzz-sql2/src" || exit 1
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/review-fuzz-sql2-target
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1700 \
  cargo build --release --locked --bin esuyo-server 2>&1 | tail -20
echo "BUILD_RC=${PIPESTATUS[0]}"
ls -l /dev/shm/review-fuzz-sql2-target/release/esuyo-server 2>&1
