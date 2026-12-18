#!/bin/bash
# review-cc targeted tests x3 (no full suites). dev-03, shared bench.lock.
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/review-cc-target CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$HOME/bench/wt-review-cc/src" || exit 1
LOG="$HOME/bench/wt-review-cc/targeted.log"
: > "$LOG"
for round in 1 2 3; do
  echo "=== ROUND $round ===" | tee -a "$LOG"
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1200 cargo test \
    --test constraints --test transactions_repl --test transactions_pg \
    --test update_replication --test compression_sql 2>&1 | tee -a "$LOG"
  echo "ROUND${round}_INTEGRATION_RC=${PIPESTATUS[0]}" | tee -a "$LOG"
  for t in compress_after_explicit_tx_new_symbols_applies_on_replica \
           update_of_staged_row_visible_in_block_on_replicated_engine \
           merged_snapshot_id_spaces; do
    flock -s -w 3600 "$HOME/bench/bench.lock" timeout 600 cargo test --lib "$t" 2>&1 | tee -a "$LOG"
    echo "ROUND${round}_LIB_${t}_RC=${PIPESTATUS[0]}" | tee -a "$LOG"
  done
done
# delete test executables after runs (per MACHINES.md)
find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo "TARGETED_DONE" | tee -a "$LOG"
grep -E 'test result:|ROUND[0-9]_' "$LOG" | tail -60
