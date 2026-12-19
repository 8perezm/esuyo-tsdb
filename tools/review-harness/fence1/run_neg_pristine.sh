#!/bin/bash
# Negative control: new raft_fence e2e on pristine main must FAIL
# (2-node fence/vote deadlock: no leader within the bound).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
W=~/bench/wt-fix-fence1-d3
mkdir -p "$W/pristine"
tar -xzf ~/bench/pristine-main-f534fec.tgz -C "$W/pristine"
P=$(find "$W/pristine" -maxdepth 2 -name Cargo.toml | head -1)
PDIR=$(dirname "$P")
echo "PRISTINE_DIR=$PDIR"
cp "$W/src/tests/raft_fence.rs" "$PDIR/tests/raft_fence.rs"
cd "$PDIR" || exit 99
export CARGO_TARGET_DIR=/dev/shm/fence1-pristine-target
echo "START_NEG $(date -u)"
flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo test --features server --test raft_fence -- --nocapture > "$W/neg-pristine.log" 2>&1
echo "NEG_RC=$?"
tail -25 "$W/neg-pristine.log"
find /dev/shm/fence1-pristine-target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo "DONE_NEG $(date -u)"
