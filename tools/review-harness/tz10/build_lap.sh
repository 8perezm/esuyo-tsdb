#!/bin/bash
# tz10 laptop release builds: branch (current tree in ~/bench/wt-tz10-lap/src)
# and byte-exact pristine main 87e38cb. One shared target, sequential.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/tz10-target
BASE=$HOME/bench/wt-tz10-lap
mkdir -p "$BASE/bin" "$BASE/log" "$BASE/pristine"
T=/dev/shm/tz10-target
echo "=== BUILD BRANCH $(date -u) ==="; uptime; df -h /dev/shm | tail -1
cd "$BASE/src" || exit 9
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo build --release --bin esuyo-server > "$BASE/log/build_branch_pre.log" 2>&1
echo "BRANCH_RC=$?"
cp -f "$T/release/esuyo-server" "$BASE/bin/esuyo-server-branch-pre" || exit 9
echo "=== BUILD PRISTINE 87e38cb $(date -u) ==="
tar -xzf ~/bench/pristine-main-87e38cb.tgz -C "$BASE/pristine" || exit 9
cd "$BASE/pristine" || exit 9
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo build --release --bin esuyo-server > "$BASE/log/build_main.log" 2>&1
echo "MAIN_RC=$?"
cp -f "$T/release/esuyo-server" "$BASE/bin/esuyo-server-main" || exit 9
echo "=== DONE $(date -u) ==="; ls -l "$BASE/bin"
