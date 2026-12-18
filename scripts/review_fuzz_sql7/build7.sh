#!/bin/bash
# Build three release binaries from ONE source dir / ONE target dir.
#   es-final = this branch HEAD (round-7 fix)
#   es-main  = main (2bb74f3), via to_main7.patch
#   es-prev  = round-7 parent (18c06f7^), via to_prev7.patch
set -u
W="$HOME/bench/wt-review-fuzz-sql6-srv"
cd "$W/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$W/target"
L="$HOME/bench/bench.lock"

build() {
  local tag="$1"
  date -u
  flock -s -w 3600 "$L" timeout 1500 cargo build --release
  local rc=$?
  echo "BUILD_${tag}_RC=$rc"
  if [ $rc -eq 0 ]; then
    cp -f "$W/target/release/esuyo-server" "$W/es-$tag"
    ls -lh "$W/es-$tag"
  fi
  date -u
}

echo "=== build branch final (es-final) ==="
build final

echo "=== build main (es-main) ==="
patch -p1 --forward < "$W/to_main7.patch" > "$W/patch_apply_main.log" 2>&1 || { echo PATCH_MAIN_APPLY_FAIL; exit 1; }
build main
patch -p1 -R < "$W/to_main7.patch" > "$W/patch_revert_main.log" 2>&1 || { echo PATCH_MAIN_REVERT_FAIL; exit 1; }

echo "=== build round-7 parent (es-prev) ==="
patch -p1 --forward < "$W/to_prev7.patch" > "$W/patch_apply_prev.log" 2>&1 || { echo PATCH_PREV_APPLY_FAIL; exit 1; }
build prev
patch -p1 -R < "$W/to_prev7.patch" > "$W/patch_revert_prev.log" 2>&1 || { echo PATCH_PREV_REVERT_FAIL; exit 1; }

echo "=== rebuild final to leave tree clean (es-final2) ==="
build final2
date -u
echo DONE_BUILD_ALL
