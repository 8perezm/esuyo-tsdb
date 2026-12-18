#!/bin/bash
# Targeted gates x3 for review-txdml5 (server).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR=$HOME/bench/wt-review-txdml4-srv/target
cd "$HOME/bench/wt-review-txdml4-srv/src" || exit 2
TESTS="--test backup_online --test backup_offline --test transactions_pg --test transactions_repl --test delete_equivalence --test snapshot_two_phase --test raft_cluster --test repl_apply --test delete_crash"
for i in 1 2 3; do
  echo "=== targeted round $i $(date -u) ==="
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo test --all-features --no-fail-fast $TESTS > "$HOME/bench/wt-review-txdml4-srv/targeted-$i.log" 2>&1
  echo "RC_$i=$?"
  grep -E "^test result:|running [0-9]+ test|^error|FAILED|panicked|failures:" "$HOME/bench/wt-review-txdml4-srv/targeted-$i.log" | tail -40
done
find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
echo "TARGETED_DONE $(date -u)"
