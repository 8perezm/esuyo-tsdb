#!/usr/bin/env bash
# Revised server stress. The first pass used a 90 s per-process timeout;
# with the serial lock the 6 lib tests run one-at-a-time, so under load ~20
# the process legitimately exceeded 90 s (rc=124 harness timeouts, not
# assertion failures). This pass gives the serialized binary 200 s and
# uses fewer runs to fit the time budget.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export TMPDIR="$HOME/bench/revflaky7-tmp"; mkdir -p "$TMPDIR"
ST="$HOME/bench/wt-review-flaky-tests2-srv/src/scripts/flaky6/stress.sh"
B="$HOME/bench/revflaky7-bins"
OUT="$HOME/bench/revflaky7-stress-srv"; mkdir -p "$OUT"
LIB6="checkpoint_worker_certifies_only_sampled_prefix \
checkpointed_bit_rot_detected_by_verify_table_and_reopen \
chunked_delete_marker_replay_survives_split_watermark \
periodic_checkpoint_marks_sampled_prefix_off_writer_thread \
delete_update_sync_columns_before_publishing_pointer \
throttled_checkpoint_runs_detached_and_advances_watermark"
IDX=server_tests::snapshot_carries_index_definitions
SEL=stalled_stream_statement_timeout_frees_blocking_thread
cd "$HOME/bench/wt-review-flaky-tests2-srv/src" || exit 1
echo "=== STRESS2 START $(date -u +%FT%TZ) ==="
EXACT=0 bash "$ST" "$B/lib-fix" "$LIB6" 20 8 "$OUT/lib-fix2.log" 200
EXACT=1 bash "$ST" "$B/indexes-main" "$IDX" 40 8 "$OUT/indexes-main.log" 90
EXACT=1 bash "$ST" "$B/indexes-fix"  "$IDX" 40 8 "$OUT/indexes-fix.log"  90
EXACT=1 bash "$ST" "$B/select-main" "$SEL" 30 8 "$OUT/select-main.log" 90
export RUST_TEST_THREADS=16
EXACT=0 taskset -c 0,1 bash "$ST" "$B/lib-main" "$LIB6" 5 16 "$OUT/lib-main-hard.log" 200
EXACT=0 taskset -c 0,1 bash "$ST" "$B/lib-fix"  "$LIB6" 5 16 "$OUT/lib-fix-hard.log"  200
unset RUST_TEST_THREADS
echo "=== STRESS2 END $(date -u +%FT%TZ) ==="
grep -H SUMMARY "$OUT"/*2.log "$OUT"/indexes-*.log "$OUT"/select-main.log "$OUT"/*-hard.log
