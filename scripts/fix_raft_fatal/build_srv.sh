#!/bin/bash
# Build release esuyo-server on the server (called on miguel@192.168.5.40).
set -u
cd "$HOME/bench/wt-fix-raft-fatal-srv/src" || exit 2
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-fix-raft-fatal-srv/target"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1500 cargo build --release --all-features --bin esuyo-server
echo "BUILD_RC=$?"
ls -lh "$CARGO_TARGET_DIR/release/esuyo-server" 2>/dev/null
df -h "$HOME/bench" | tail -1
