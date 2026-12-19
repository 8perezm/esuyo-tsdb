#!/usr/bin/env bash
set -u
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_TARGET_DIR="$HOME/bench/wt-review-backup/target"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6
cd "$HOME/bench/wt-review-backup/src" || exit 99
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo build --bins
echo "BUILD_EXIT=$?"
