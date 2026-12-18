#!/bin/bash
# dev-03 fallback: compile the two trial merges and run the raft targeted tests.
set -x
export PATH=/home/agent/.local/bin:/home/agent/.cargo/bin:$PATH
export CC=/home/agent/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
export CARGO_TARGET_DIR=/dev/shm/review-snap2-target
R=/home/agent/bench/wt-review-snap2-d3
cd $R/merge
for T in wedge3 compress1; do
  rm -rf "$CARGO_TARGET_DIR"
  flock -s -w 3600 ~/bench/bench.lock timeout 1200 \
      cargo test --all-features --manifest-path $T/Cargo.toml --lib repl::raft --no-run \
      > $R/merge/$T-d3-build.log 2>&1
  BRC=$?
  echo ${T}_D3_BUILD_RC=$BRC >> $R/merge/merge-d3-results.log
  if [ "$BRC" = 0 ]; then
    flock -s -w 3600 ~/bench/bench.lock timeout 900 \
      cargo test --all-features --manifest-path $T/Cargo.toml --test raft_snapshot_stream \
      >> $R/merge/merge-d3-results.log 2>&1
    echo ${T}_D3_STREAM_RC=$? >> $R/merge/merge-d3-results.log
    flock -s -w 3600 ~/bench/bench.lock timeout 900 \
      cargo test --all-features --manifest-path $T/Cargo.toml --lib repl::raft \
      >> $R/merge/merge-d3-results.log 2>&1
    echo ${T}_D3_LIBRAFT_RC=$? >> $R/merge/merge-d3-results.log
  fi
  find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path "*/out/*" -maxdepth 4 \
      -type f -executable -delete 2>/dev/null
done
rm -rf "$CARGO_TARGET_DIR"
echo MERGE_COMPILE_D3_DONE >> $R/merge/merge-d3-results.log
