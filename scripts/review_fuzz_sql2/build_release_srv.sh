#!/bin/bash
set -o pipefail
cd "$HOME/bench/wt-review-fuzz-sql2-srv/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3500 cargo build --release --locked --bin esuyo-server 2>&1 | tail -40
echo "BUILD_RC=${PIPESTATUS[0]}"
ls -l "$HOME/bench/wt-review-fuzz-sql2-srv/src/target/release/esuyo-server" 2>&1
