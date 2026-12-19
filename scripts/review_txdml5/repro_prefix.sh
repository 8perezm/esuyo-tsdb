#!/bin/bash
# Build pre-fix tree's backup_online test and show high4 hangs (server).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR=$HOME/bench/wt-review-txdml4-prefix-target
cd $HOME/bench/wt-review-txdml4-srv/prefix || exit 2
echo "PREFIX_BUILD_START $(date -u)"
flock -s -w 3600 $HOME/bench/bench.lock timeout 1800 cargo test --all-features --no-run --test backup_online > $HOME/bench/wt-review-txdml4-srv/prefix-build.log 2>&1
echo "PREFIX_BUILD_RC=$?"
tail -4 $HOME/bench/wt-review-txdml4-srv/prefix-build.log
BIN=$(grep -oE '/[^ ]+/deps/backup_online-[a-f0-9]+' $HOME/bench/wt-review-txdml4-srv/prefix-build.log | head -1)
echo "PREFIX_TEST_BIN=$BIN"
echo "PREFIX_RUN_START $(date -u)"
if [ -x "$BIN" ]; then
  timeout 90 "$BIN" --exact high4_backup_inside_explicit_tx_refused --nocapture > $HOME/bench/wt-review-txdml4-srv/prefix-run.log 2>&1
  echo "PREFIX_RUN_RC=$? (124 = timed out = HUNG as expected)"
  tail -30 $HOME/bench/wt-review-txdml4-srv/prefix-run.log
else
  echo "PREFIX_BIN_MISSING"
fi
echo "PREFIX_DONE $(date -u)"
