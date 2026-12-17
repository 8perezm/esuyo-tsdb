#!/bin/bash
# Build final / main / prev release binaries on the laptop (one target dir).
set -u
W="$HOME/bench/wt-review-fuzz-sql7"
cd "$W/src" || exit 1
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/review-fuzz-sql7-target
L="$HOME/bench/bench.lock"

build() {
  local tag="$1"
  flock -s -w 3600 "$L" timeout 1500 cargo build --release
  local rc=$?
  echo "BUILD_${tag}_RC=$rc"
  if [ $rc -eq 0 ]; then cp -f "$CARGO_TARGET_DIR/release/esuyo-server" "$W/es-$tag"; fi
}

echo "=== final ==="; date -u
build final
echo "=== main ==="
patch -p1 --forward < "$W/to_main7.patch" > "$W/apl_main.log" 2>&1 || { echo PATCH_MAIN_FAIL; exit 1; }
build main
patch -p1 -R < "$W/to_main7.patch" > "$W/rpl_main.log" 2>&1 || { echo REVERT_MAIN_FAIL; exit 1; }
echo "=== prev ==="
patch -p1 --forward < "$W/to_prev7.patch" > "$W/apl_prev.log" 2>&1 || { echo PATCH_PREV_FAIL; exit 1; }
build prev
patch -p1 -R < "$W/to_prev7.patch" > "$W/rpl_prev.log" 2>&1 || { echo REVERT_PREV_FAIL; exit 1; }
date -u
echo DONE_BUILD_LAP
