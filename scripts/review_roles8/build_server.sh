#!/bin/bash
# Run on the server under ~/bench/wt-review-roles7-srv/src
set -o pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-roles7-srv/target"
cd "$HOME/bench/wt-review-roles7-srv/src" || exit 99
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo build --release --all-features --bins 2>&1 | tee "$HOME/bench/wt-review-roles7-srv/build.log"
rc=$?
echo "BUILD_RC=$rc"
exit $rc
