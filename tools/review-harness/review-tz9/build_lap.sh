#!/bin/bash
# Build BOTH release binaries from the final trees on the laptop (detached).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/review-tz9-target
mkdir -p ~/bench/wt-review-tz9-lap/bin ~/bench/wt-review-tz9-lap/log
T=/dev/shm/review-tz9-target
echo "=== BUILD BRANCH $(date -u) ==="
cd ~/bench/wt-review-tz9-lap || exit 9
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo build --release --bin esuyo-server > ~/bench/wt-review-tz9-lap/log/build_branch.log 2>&1
echo "BRANCH_RC=$?"
cp -f "$T/release/esuyo-server" ~/bench/wt-review-tz9-lap/bin/esuyo-server-branch
ls -l ~/bench/wt-review-tz9-lap/bin/esuyo-server-branch
echo "=== BUILD MAIN $(date -u) ==="
cd ~/bench/wt-review-tz9-main || exit 9
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo build --release --bin esuyo-server > ~/bench/wt-review-tz9-main/log/build_main.log 2>&1
echo "MAIN_RC=$?"
cp -f "$T/release/esuyo-server" ~/bench/wt-review-tz9-lap/bin/esuyo-server-main
ls -l ~/bench/wt-review-tz9-lap/bin/esuyo-server-main
echo "=== DONE $(date -u) ==="
