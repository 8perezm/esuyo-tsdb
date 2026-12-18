#!/bin/bash
# Release builds of pristine vs split exec.rs from the SAME tarball (laptop).
set -uo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/review-b0-target
B=~/bench/review-b0/perf
mkdir -p "$B/bins"
cd "$B/p" || exit 9
/usr/bin/time -f 'pristine_build_wall=%e' bash -c 'flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo build --release --bin esuyo-server' > "$B/pristine-build.log" 2>&1
echo "pristine_build_rc=$? $(tail -1 "$B/pristine-build.log")"
cp "$CARGO_TARGET_DIR/release/esuyo-server" "$B/bins/bin-pristine"
cd "$B/s" || exit 9
/usr/bin/time -f 'split_build_wall=%e' bash -c 'flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo build --release --bin esuyo-server' > "$B/split-build.log" 2>&1
echo "split_build_rc=$? $(tail -1 "$B/split-build.log")"
cp "$CARGO_TARGET_DIR/release/esuyo-server" "$B/bins/bin-split"
ls -l "$B/bins"
sha256sum "$B/bins"/*
echo PERF_BUILD_DONE
