#!/bin/bash
# dev-02 (brief-requested host): compile the two trial merges and run raft targeted tests.
# Narrowed to the two required targets to avoid the all-targets linker SIGABRT in RAM.
set -x
export PATH=/home/miguel/.local/bin:/home/miguel/.cargo/bin:$PATH
export CC=/home/miguel/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=4
R=/home/miguel/bench/wt-review-snap2-srv
cd $R/merge
for T in wedge3 compress1; do
  export CARGO_TARGET_DIR=$R/merge/target-$T
  rm -rf "$CARGO_TARGET_DIR"
  flock -s -w 3600 ~/bench/bench.lock timeout 1200 \
      cargo test --all-features --manifest-path $T/Cargo.toml --lib repl::raft --no-run \
      > $R/merge/$T-d2-build.log 2>&1
  BRC=$?
  echo ${T}_D2_BUILD_RC=$BRC >> $R/merge/merge-d2-results.log
  if [ "$BRC" = 0 ]; then
    flock -s -w 3600 ~/bench/bench.lock timeout 900 \
      cargo test --all-features --manifest-path $T/Cargo.toml --test raft_snapshot_stream \
      >> $R/merge/merge-d2-results.log 2>&1
    echo ${T}_D2_STREAM_RC=$? >> $R/merge/merge-d2-results.log
    flock -s -w 3600 ~/bench/bench.lock timeout 900 \
      cargo test --all-features --manifest-path $T/Cargo.toml --lib repl::raft \
      >> $R/merge/merge-d2-results.log 2>&1
    echo ${T}_D2_LIBRAFT_RC=$? >> $R/merge/merge-d2-results.log
  fi
  find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path "*/out/*" -maxdepth 4 \
      -type f -executable -delete 2>/dev/null
done
echo MERGE_COMPILE_D2_DONE >> $R/merge/merge-d2-results.log
