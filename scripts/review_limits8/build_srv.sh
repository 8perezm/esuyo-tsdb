#!/bin/bash
# Build fixed + main release server binaries on the shared server.
set -eo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-limits-batch-srv/target"
mkdir -p "$CARGO_TARGET_DIR"
cd "$HOME/bench/wt-review-limits-batch-srv/src"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo build --release --bin esuyo-server
cp "$CARGO_TARGET_DIR/release/esuyo-server" "$HOME/bench/lb-fixed-server"
echo FIXED_BUILT
cd "$HOME/bench/wt-review-limits-batch-main-src"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo build --release --bin esuyo-server
cp "$CARGO_TARGET_DIR/release/esuyo-server" "$HOME/bench/lb-main-server"
echo BUILDS_DONE
