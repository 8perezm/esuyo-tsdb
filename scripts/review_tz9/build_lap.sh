#!/bin/bash
# Build release binaries of branch FINAL tree and byte-exact pristine main on laptop.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/review-tz8-target
BASE=$HOME/bench/wt-review-tz8-lap
mkdir -p "$BASE/bin" "$BASE/log" "$BASE/pristine"
echo "=== uptime ==="; uptime
echo "=== df /dev/shm ==="; df -h /dev/shm | tail -1

echo "=== BUILD BRANCH (final tree incl assignment-cast fix) ==="
cd "$BASE/src" || exit 1
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo build --release --bin esuyo-server >"$BASE/log/build_branch.log" 2>&1
rc=$?; tail -5 "$BASE/log/build_branch.log"; echo BRANCH_RC=$rc
[ $rc -ne 0 ] && exit 1
cp "$CARGO_TARGET_DIR/release/esuyo-server" "$BASE/bin/esuyo-server-branch" || exit 1
echo BRANCH_BUILT

echo "=== EXTRACT + BUILD PRISTINE MAIN (7491fff) ==="
tar -xzf ~/bench/pristine-main-7491fff.tgz -C "$BASE/pristine" || exit 1
cd "$BASE/pristine" || exit 1
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo build --release --bin esuyo-server >"$BASE/log/build_main.log" 2>&1
rc=$?; tail -5 "$BASE/log/build_main.log"; echo MAIN_RC=$rc
[ $rc -ne 0 ] && exit 1
cp "$CARGO_TARGET_DIR/release/esuyo-server" "$BASE/bin/esuyo-server-main" || exit 1
echo MAIN_BUILT
ls -l "$BASE/bin"
