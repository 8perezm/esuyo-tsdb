#!/bin/bash
cd "$HOME/bench/wt-review-fuzz-sql3-srv/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 \
  cargo build --release --locked --bin esuyo-server > "$HOME/bench/wt-review-fuzz-sql3-srv/relbuild.log" 2>&1
rc=$?
echo "BUILD_RC=$rc"
tail -6 "$HOME/bench/wt-review-fuzz-sql3-srv/relbuild.log"
ls -l target/release/esuyo-server 2>&1
