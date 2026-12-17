#!/bin/bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$HOME/bench/wt-fix-compress1-srv/target" CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$HOME/bench/wt-fix-compress1-srv/src" || exit 1
exec flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo build --release --bin esuyo-server
