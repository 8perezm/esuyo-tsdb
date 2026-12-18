#!/bin/bash
# Review-tz10 laptop release builds (branch + byte-exact pristine main f534fec).
set -euo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/review-tz10-target
BASE=$HOME/bench/wt-review-tz10-lap
mkdir -p "$BASE/bin" "$BASE/log"
echo "START $(date -u) load=$(cat /proc/loadavg)"
cd "$BASE"
echo "BUILD_BRANCH_START $(date -u)"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo build --release --bin esuyo-server 2>&1 | tee "$BASE/log/build_branch.log"
cp /dev/shm/review-tz10-target/release/esuyo-server "$BASE/bin/esuyo-server-branch"
echo "BUILD_BRANCH_DONE $(date -u)"
cd "$BASE/pristine-main"
echo "BUILD_MAIN_START $(date -u)"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo build --release --bin esuyo-server 2>&1 | tee "$BASE/log/build_main.log"
cp /dev/shm/review-tz10-target/release/esuyo-server "$BASE/bin/esuyo-server-main"
echo "BUILD_MAIN_DONE $(date -u)"
sha256sum "$BASE/bin/esuyo-server-branch" "$BASE/bin/esuyo-server-main"
