#!/bin/bash
# Detached bench build (release, then debug) for the wirefuzz audit.
# Launched via: nohup bash scripts/review_wirefuzz/build_bench.sh > ~/bench/wt-review-wirefuzz/build.log 2>&1 &
set -u
cd "$(dirname "$0")/../.." || exit 1
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_TARGET_DIR=$HOME/bench/wt-review-wirefuzz/target
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
echo "=== release build $(date) ==="
# NOTE: the two-slot cargo wrapper queues *inside* this timeout, so the
# budget must cover an unbounded slot wait plus the compile itself.
flock -s -w 3600 ~/bench/bench.lock timeout 7200 cargo build --release --all-features
echo "RELEASE_EXIT=$?"
ls -la "$CARGO_TARGET_DIR/release/esuyo-server" "$CARGO_TARGET_DIR/release/esuyo-gateway" 2>&1
echo "=== debug build $(date) ==="
flock -s -w 3600 ~/bench/bench.lock timeout 7200 cargo build --all-features
echo "DEBUG_EXIT=$?"
ls -la "$CARGO_TARGET_DIR/debug/esuyo-server" "$CARGO_TARGET_DIR/debug/esuyo-gateway" 2>&1
echo "=== fmt/clippy $(date) ==="
flock -s -w 3600 ~/bench/bench.lock timeout 1200 cargo fmt --check
echo "FMT_EXIT=$?"
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo clippy --all-features --all-targets -- -D warnings 2>&1 | tail -n 20
echo "CLIPPY_EXIT=${PIPESTATUS[0]}"
echo "BUILD_BENCH_DONE $(date)"
