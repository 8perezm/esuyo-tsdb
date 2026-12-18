#!/bin/bash
# Build debug esuyo-server + test binaries on dev-02 for correctness probes.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
BASE=$HOME/bench/wt-review-tz8-srv
mkdir -p "$BASE/log"
echo "=== uptime ==="; uptime
echo "=== df ==="; df -h ~ | tail -1
cd "$BASE" || exit 1

echo "=== BUILD DEBUG SERVER ==="
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo build --bin esuyo-server >"$BASE/log/build_debug.log" 2>&1
rc=$?; tail -8 "$BASE/log/build_debug.log"; echo DEBUG_RC=$rc
[ $rc -ne 0 ] && exit 1
echo SRV_DEBUG_BUILT
ls -l "$BASE/target/debug/esuyo-server"
