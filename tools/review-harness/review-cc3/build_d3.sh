#!/bin/bash
# dev-03 debug server build for review-cc3 probes (target on /dev/shm).
set -u
ROOT="$HOME/bench/wt-review-cc3"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6
export CARGO_TARGET_DIR=/dev/shm/cc3-d3-target
cd "$ROOT/src" || exit 9
echo "D3_BUILD_START $(date -u +%FT%TZ) load=$(uptime | sed -E 's/.*average: ([0-9.]+),.*/\1/')" >> "$ROOT/build-d3.log"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 \
  cargo build --bin esuyo-server > "$ROOT/build-d3-cargo.log" 2>&1
rc=$?
echo "$rc" > "$ROOT/build-d3.rc"
if [ "$rc" -eq 0 ]; then cp "$CARGO_TARGET_DIR/debug/esuyo-server" "$ROOT/esuyo-debug"; fi
echo "D3_BUILD_DONE rc=$rc $(date -u +%FT%TZ)" >> "$ROOT/build-d3.log"
touch "$ROOT/build-d3.done"
