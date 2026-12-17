#!/bin/bash
# Rebuild es-prev from a corrected to_prev7.patch (round-7 parent).
set -u
W="$HOME/bench/wt-review-fuzz-sql6-srv"
cd "$W/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$W/target"
L="$HOME/bench/bench.lock"
patch -p1 --forward < "$W/to_prev7.patch" > "$W/patch_apply_prev2.log" 2>&1 || { echo PATCH_PREV2_APPLY_FAIL; exit 1; }
date -u
flock -s -w 3600 "$L" timeout 1500 cargo build --release
rc=$?
echo BUILD_PREV2_RC=$rc
if [ $rc -eq 0 ]; then cp -f "$W/target/release/esuyo-server" "$W/es-prev"; ls -lh "$W/es-prev"; fi
patch -p1 -R < "$W/to_prev7.patch" > "$W/patch_revert_prev2.log" 2>&1 || { echo PATCH_PREV2_REVERT_FAIL; exit 1; }
date -u
echo DONE_PREV2
