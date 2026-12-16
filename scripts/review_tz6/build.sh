#!/bin/bash
# Build esuyo-server for review-tz6 on the laptop.
# usage: build.sh debug|release
set -u
MODE=${1:-debug}
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_TARGET_DIR=$HOME/bench/wt-review-tz6/target
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0
cd $HOME/bench/wt-review-tz6/src
if [ "$MODE" = release ]; then
  flock -s -w 3600 $HOME/bench/bench.lock timeout 3600 cargo build --release --bin esuyo-server
else
  flock -s -w 3600 $HOME/bench/bench.lock timeout 3600 cargo build --bin esuyo-server
fi
rc=$?
echo BUILD_RC=$rc
exit $rc
