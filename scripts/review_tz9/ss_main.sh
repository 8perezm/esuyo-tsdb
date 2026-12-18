#!/bin/bash
# Rerun the full-suite failing test on PRISTINE main for comparison.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd ~/bench/wt-review-tz8-pristine
echo "SS_MAIN_START $(date -u)"
# Build just this test binary first (shared lock), then run alone 10x.
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo test --all-features --test select_stream --no-run > ~/bench/wt-review-tz8-pristine/ss_build.log 2>&1
echo "SS_MAIN_BUILD_RC=$? $(date -u)"
tail -3 ~/bench/wt-review-tz8-pristine/ss_build.log
pass=0; fail=0
for i in $(seq 1 10); do
  flock -s -w 3600 ~/bench/bench.lock timeout 180 cargo test --all-features --test select_stream stalled_stream_statement_timeout_frees_blocking_thread -- --exact > ~/bench/wt-review-tz8-pristine/ss_rerun_$i.log 2>&1
  if grep -q "test result: ok" ~/bench/wt-review-tz8-pristine/ss_rerun_$i.log; then pass=$((pass+1)); else fail=$((fail+1)); fi
done
echo "SELECT_STREAM_PRISTINE_MAIN_RERUN10 pass=$pass fail=$fail $(date -u)"
for i in $(seq 1 10); do grep -h "^test result:" ~/bench/wt-review-tz8-pristine/ss_rerun_$i.log | head -1; done
echo "SS_MAIN_DONE $(date -u)"
