#!/usr/bin/env bash
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$HOME/bench/wt-review-tz5-srv/target"
cd "$HOME/bench/wt-review-tz5-srv/src" || exit 1
exec flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo build --bin esuyo-server
