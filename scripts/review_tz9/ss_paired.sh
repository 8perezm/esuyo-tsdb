#!/bin/bash
# Interleaved A/B rerun of the flaky select_stream test: branch vs pristine main,
# same load window. Each uses its own prebuilt test binary/target.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
BR=~/bench/wt-review-tz8-srv
PM=~/bench/wt-review-tz8-pristine
T=stalled_stream_statement_timeout_frees_blocking_thread
echo "SS_PAIRED_START $(date -u) load=$(cut -d' ' -f1-3 /proc/loadavg)"
bp=0; bf=0; pp=0; pf=0
for i in $(seq 1 10); do
  for tree in branch pristine; do
    if [ "$tree" = branch ]; then D=$BR; else D=$PM; fi
    flock -s -w 3600 ~/bench/bench.lock timeout 180 bash -c "cd $D && cargo test --all-features --test select_stream $T -- --exact" > "$D/ss_paired_$i.log" 2>&1
    rc=$?
    if grep -q "test result: ok" "$D/ss_paired_$i.log"; then
      [ "$tree" = branch ] && bp=$((bp+1)) || pp=$((pp+1))
    else
      [ "$tree" = branch ] && bf=$((bf+1)) || pf=$((pf+1))
    fi
  done
done
echo "SS_PAIRED branch pass=$bp fail=$bf | pristine pass=$pp fail=$pf $(date -u) load=$(cut -d' ' -f1-3 /proc/loadavg)"
