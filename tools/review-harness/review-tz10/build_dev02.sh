#!/bin/bash
# Review-tz10 dev-02 debug build of the final tree.
set -euo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
BASE=$HOME/bench/wt-review-tz10-srv
cd "$BASE"
echo "START $(date -u) load=$(cat /proc/loadavg)"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo build --bin esuyo-server 2>&1 | tee "$BASE/log/build_debug.log"
cp target/debug/esuyo-server "$BASE/bin-esuyo-server"
echo "BUILD_DEBUG_DONE $(date -u)"
