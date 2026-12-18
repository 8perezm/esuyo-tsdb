#!/bin/bash
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6
export CARGO_TARGET_DIR=/dev/shm/review-tz9-d3-target
cd ~/bench/wt-review-tz9-d3 || exit 9
mkdir -p ~/bench/wt-review-tz9-d3/log
echo "=== D3 BUILD $(date -u) ==="
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo build --bin esuyo-server 2>&1 | tail -10
echo "D3_BUILD_RC=${PIPESTATUS[0]}"
ls -l "$CARGO_TARGET_DIR/debug/esuyo-server"
echo "=== D3 BUILD DONE $(date -u) ==="
