#!/bin/bash
# Mandatory gates for review-tz6 (background, logs under ~/bench/wt-review-tz6).
set -u
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_TARGET_DIR=$HOME/bench/wt-review-tz6/target
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0
cd $HOME/bench/wt-review-tz6/src
W=$HOME/bench/wt-review-tz6
echo GATES_START > $W/gates_status.log
flock -s -w 3600 $HOME/bench/bench.lock timeout 900 cargo fmt --check >$W/fmt.log 2>&1
echo FMT_RC=$? >> $W/gates_status.log
flock -s -w 3600 $HOME/bench/bench.lock timeout 2400 cargo clippy --all-features --all-targets -- -D warnings >$W/clippy.log 2>&1
echo CLIPPY_RC=$? >> $W/gates_status.log
flock -s -w 3600 $HOME/bench/bench.lock timeout 2400 cargo test --all-features --no-fail-fast >$W/test.log 2>&1
echo TEST_RC=$? >> $W/gates_status.log
echo GATES_DONE >> $W/gates_status.log
