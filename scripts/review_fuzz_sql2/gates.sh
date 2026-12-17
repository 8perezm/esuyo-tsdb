#!/bin/bash
set -o pipefail
cd "$HOME/bench/wt-review-fuzz-sql2-srv/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
echo "===== FMT ====="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 600 cargo fmt --check 2>&1 | tail -30
echo "FMT_RC=${PIPESTATUS[0]}"
echo "===== CLIPPY ====="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo clippy --all-features --all-targets -- -D warnings 2>&1 | tail -60
echo "CLIPPY_RC=${PIPESTATUS[0]}"
