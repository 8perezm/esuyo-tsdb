#!/bin/bash
# Negative control at unit level: the vote-decision unit test must
# FAIL on the unsafe (vote-for-anyone) scratch copy.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
W=~/bench/wt-fix-fence1-d3
cd "$W/unsafe-src" || exit 99
CARGO_TARGET_DIR=/dev/shm/fence1-unsafe-test-target flock -s -w 3600 ~/bench/bench.lock timeout 1200 cargo test --features server --lib fenced_may_vote_only_for_covering_candidate -- --nocapture > "$W/unsafe-unit.log" 2>&1
echo "UNSAFE_UNIT_RC=$?"
tail -20 "$W/unsafe-unit.log"
echo "DONE_UNSAFE_UNIT $(date -u)"
