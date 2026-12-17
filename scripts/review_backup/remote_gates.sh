#!/usr/bin/env bash
set -u
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_TARGET_DIR="$HOME/bench/wt-review-backup/target"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$HOME/bench/wt-review-backup/src" || exit 99
run() { echo "=== $* ==="; flock -s -w 3600 "$HOME/bench/bench.lock" timeout 7200 cargo "$@" 2>&1; echo "EXIT=$?"; }
run fmt --check
run clippy --all-features --all-targets -- -D warnings
run test --all-features --test backup_online --test backup_offline --test backup_snapshot --no-fail-fast
run test --all-features --no-fail-fast
echo "GATES-DONE"
