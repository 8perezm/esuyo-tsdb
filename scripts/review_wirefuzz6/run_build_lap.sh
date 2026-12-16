#!/bin/bash
set -u
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/wf6-target
cd "$HOME/bench/wt-review-wirefuzz6/src" || exit 1
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1500 cargo build --release \
  --bin esuyo-server --bin esuyo-gateway > "$HOME/bench/wf6-build-rel.log" 2>&1
echo "REL_RC=$?" >> "$HOME/bench/wf6-build-rel.log"
cp /dev/shm/wf6-target/release/esuyo-server "$HOME/bench/wf6-esuyo-server" 2>/dev/null
cp /dev/shm/wf6-target/release/esuyo-gateway "$HOME/bench/wf6-esuyo-gateway" 2>/dev/null
echo BUILD_SCRIPT_DONE >> "$HOME/bench/wf6-build-rel.log"
