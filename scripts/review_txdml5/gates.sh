#!/bin/bash
# Gates for independent review-txdml5 (server).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR=$HOME/bench/wt-review-txdml4-srv/target
cd "$HOME/bench/wt-review-txdml4-srv/src" || exit 2
echo "GATES_START $(date -u)"
echo '### fmt ###'
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 600 cargo fmt --all --check 2>&1
echo "FMT_RC=$?"
echo '### clippy ###'
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3600 cargo clippy --all-features --all-targets -- -D warnings > "$HOME/bench/wt-review-txdml4-srv/clippy.log" 2>&1
echo "CLIPPY_RC=$?"
tail -30 "$HOME/bench/wt-review-txdml4-srv/clippy.log"
echo "GATES_END $(date -u)"
