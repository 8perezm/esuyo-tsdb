#!/bin/bash
# usage: build_both.sh   (builds pristine-main and branch release binaries)
set -u
ROOT="$HOME/bench/cat8rev"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 ESUYO_CARGO_SLOT=1
export CARGO_TARGET_DIR=/dev/shm/cat8rev-target
mkdir -p "$ROOT/bin" "$ROOT/logs"
build_one() {
  SRC="$1"; OUT="$2"; LOG="$3"; TAG="$4"
  cd "$SRC" || return 99
  # shared target: touch sources so cargo does not skip due to preserved mtimes
  find "$SRC/src" "$SRC/tests" -name '*.rs' -exec touch {} + 2>/dev/null
  touch "$SRC/Cargo.toml" "$SRC/Cargo.lock" 2>/dev/null
  echo "BUILD $TAG $SRC -> $OUT $(date -u)"
  flock -s -w 7200 "$HOME/bench/bench.lock" timeout 5400 cargo build --release --bin esuyo-server > "$LOG" 2>&1
  RC=$?
  tail -4 "$LOG"
  echo "BUILD_RC $TAG=$RC $(date -u)"
  if [ $RC -eq 0 ]; then cp /dev/shm/cat8rev-target/release/esuyo-server "$OUT"; md5sum "$OUT"; fi
  return $RC
}
build_one "$ROOT/src-main" "$ROOT/bin/esuyo-main" "$ROOT/logs/build-main.log" main || exit 1
build_one "$ROOT/src-branch" "$ROOT/bin/esuyo-branch" "$ROOT/logs/build-branch.log" branch || exit 2
echo "BUILD_BOTH_DONE $(date -u)"
