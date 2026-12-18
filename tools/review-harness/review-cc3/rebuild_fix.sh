#!/bin/bash
# Force a real release rebuild of the fix tree after cargo reused stale
# fingerprints (both tarballs carried identical source mtimes).
set -u
ROOT="$HOME/bench/wt-review-cc3"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/cc3-target
cd "$ROOT/src" || exit 9
find . -type f -exec touch {} +
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 \
  cargo build --release --bin esuyo-server > "$ROOT/build-fix2.log" 2>&1
rc=$?
echo "$rc" > "$ROOT/build-fix2.rc"
if [ "$rc" -eq 0 ]; then
  cp "$CARGO_TARGET_DIR/release/esuyo-server" "$ROOT/esuyo-fix"
  md5sum "$ROOT/esuyo-fix" >> "$ROOT/build-driver.log"
fi
echo "REBUILD_fix_DONE rc=$rc $(date -u +%FT%TZ)" >> "$ROOT/build-driver.log"
touch "$ROOT/build-fix2.done"
