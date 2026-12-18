#!/bin/bash
# Build the pristine-main and final-fix release binaries on the laptop.
# ONE target dir of ours, shared lock, timeout, markers for a single blocking wait.
set -u
ROOT="$HOME/bench/wt-review-cc3"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/cc3-target
mkdir -p "$ROOT"
echo "BUILD_DRIVER_START $(date -u +%FT%TZ) load=$(uptime | sed -E 's/.*average: ([0-9.]+),.*/\1/')" >> "$ROOT/build-driver.log"

build_one() {
  local tag="$1" src="$2" out="$3"
  cd "$src" || { echo "BUILD_${tag}_NOSRC" >> "$ROOT/build-driver.log"; return 9; }
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 \
    cargo build --release --bin esuyo-server > "$ROOT/build-$tag.log" 2>&1
  local rc=$?
  echo "$rc" > "$ROOT/build-$tag.rc"
  if [ "$rc" -eq 0 ]; then
    cp "$CARGO_TARGET_DIR/release/esuyo-server" "$out"
    md5sum "$out" >> "$ROOT/build-driver.log"
  fi
  echo "BUILD_${tag}_DONE rc=$rc $(date -u +%FT%TZ)" >> "$ROOT/build-driver.log"
  return "$rc"
}

build_one main "$ROOT/pristine-src" "$ROOT/esuyo-main"
build_one fix  "$ROOT/src"          "$ROOT/esuyo-fix"
echo "BUILD_DRIVER_DONE $(date -u +%FT%TZ)" >> "$ROOT/build-driver.log"
touch "$ROOT/build-all.done"
