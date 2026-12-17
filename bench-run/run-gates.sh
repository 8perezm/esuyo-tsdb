#!/bin/bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$HOME/bench/wt-fix-compress1-srv/target" CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$HOME/bench/wt-fix-compress1-srv/src" || exit 1
case "$1" in
  targeted)
    for t in compression_sql raft_cluster repl_apply snapshot_two_phase backup_online; do
      echo "=== TARGET $t ==="
      flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo test --all-features --test "$t" 2>&1 | grep -E "^test result|FAILED|error\[|panicked" | head -5
      echo "=== RC $t ${PIPESTATUS[0]} ==="
      find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
    done
    ;;
  full)
    # suite slot: try 1 then 2
    exec 9>"$HOME/bench/suite-slot-1.lock"
    flock -n 9 || { exec 9>"$HOME/bench/suite-slot-2.lock"; flock -w 5400 9; }
    flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo test --all-features --no-fail-fast > "$HOME/bench/wt-fix-compress1-srv/run/full-$2.log" 2>&1
    echo "FULL_DONE rc=$?"
    grep -E "^test result" "$HOME/bench/wt-fix-compress1-srv/run/full-$2.log" | awk '{p+=$4; f+=$6} END {print "TOTAL passed="p" failed="f}'
    grep -E "FAILED|failures:" "$HOME/bench/wt-fix-compress1-srv/run/full-$2.log" | head -10
    find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
    ;;
esac
