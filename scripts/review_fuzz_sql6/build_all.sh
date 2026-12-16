#!/bin/bash
# Build three release binaries from ONE source dir / ONE target dir so only
# the esuyo crate recompiles between variants (deps are reused).
#   es-new  = branch HEAD (fix/fuzz-sql5 merged with main)
#   es-main = main (current main, source reconstructed via to_main.patch)
#   es-r4   = round-4 branch 51ddc04 (via to_r4.patch)
set -u
W="$HOME/bench/wt-review-fuzz-sql5-srv"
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

echo "=== build branch (es-new) ==="
build new

echo "=== build main (es-main) ==="
patch -p1 --forward < "$HOME/bench/to_main.patch" > "$W/patch_apply_main.log" 2>&1 || { echo PATCH_MAIN_APPLY_FAIL; exit 1; }
build main
patch -p1 -R < "$HOME/bench/to_main.patch" > "$W/patch_revert_main.log" 2>&1 || { echo PATCH_MAIN_REVERT_FAIL; exit 1; }

echo "=== build round4 (es-r4) ==="
patch -p1 --forward < "$HOME/bench/to_r4.patch" > "$W/patch_apply_r4.log" 2>&1 || { echo PATCH_R4_APPLY_FAIL; exit 1; }
build r4
patch -p1 -R < "$HOME/bench/to_r4.patch" > "$W/patch_revert_r4.log" 2>&1 || { echo PATCH_R4_REVERT_FAIL; exit 1; }

echo "=== restore branch and rebuild (es-new-final) ==="
build newfinal
date -u
echo DONE_BUILD_ALL
