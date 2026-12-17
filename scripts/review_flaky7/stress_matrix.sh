#!/usr/bin/env bash
# Independent review of fix/flaky-tests2 (batch E). Run on the laptop
# (agent@192.168.5.56) where /dev/shm targets are staged:
#   nohup bash ~/bench/wt-review-flaky-tests2/src/scripts/review_flaky7/stress_matrix.sh \
#     > ~/bench/revflaky7-matrix.out 2>&1 &
# Compares MAIN vs FIX baselines under CPU burners using the branch's
# scripts/flaky6/stress.sh (EXACT=0 => substring mode, all matching tests
# in ONE process at default parallelism, needed for sibling collisions).
set -u
export PATH="$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0

ST="$HOME/bench/wt-review-flaky-tests2/src/scripts/flaky6/stress.sh"
FIX=/dev/shm/revflaky-fix-target/debug/build/esuyo-tsdb
MAIN=/dev/shm/revflaky-main-target/debug/build/esuyo-tsdb
OUT="$HOME/bench/revflaky7-stress"
mkdir -p "$OUT"

LIB6="checkpoint_worker_certifies_only_sampled_prefix \
checkpointed_bit_rot_detected_by_verify_table_and_reopen \
chunked_delete_marker_replay_survives_split_watermark \
periodic_checkpoint_marks_sampled_prefix_off_writer_thread \
delete_update_sync_columns_before_publishing_pointer \
throttled_checkpoint_runs_detached_and_advances_watermark"

ONE=replay_end_checkpoint_does_not_synced_past_queued_seal_record
IDX=server_tests::snapshot_carries_index_definitions
SEL=stalled_stream_statement_timeout_frees_blocking_thread

cd "$HOME/bench/wt-review-flaky-tests2-main/src" || exit 1

echo "=== MATRIX START $(date -u +%FT%TZ) ==="
# item 1 (main is ~32 s/run under 8 burners, so 20 runs matches author's 7/20)
EXACT=1 bash "$ST" "$MAIN/6aee8beffc964c76/out/repl_apply-6aee8beffc964c76" "$ONE" 20 8 "$OUT/item1-main.log" 90
EXACT=1 bash "$ST" "$FIX/6aee8beffc964c76/out/repl_apply-6aee8beffc964c76"  "$ONE" 100 8 "$OUT/item1-fix.log"  90
# items 2+8: lib set (one process, default parallelism)
EXACT=0 bash "$ST" "$MAIN/369152395a8f6bcb/out/esuyo_tsdb-369152395a8f6bcb" "$LIB6" 100 8 "$OUT/lib-main.log"  90
EXACT=0 bash "$ST" "$FIX/369152395a8f6bcb/out/esuyo_tsdb-369152395a8f6bcb"  "$LIB6" 100 8 "$OUT/lib-fix.log"   90
# item 3
EXACT=1 bash "$ST" "$MAIN/973a50a27d1d9521/out/indexes-973a50a27d1d9521" "$IDX" 100 8 "$OUT/indexes-main.log" 60
EXACT=1 bash "$ST" "$FIX/973a50a27d1d9521/out/indexes-973a50a27d1d9521"  "$IDX" 100 8 "$OUT/indexes-fix.log"  60
# item 5e: select_stream failures on MAIN (report only)
EXACT=1 bash "$ST" "$MAIN/e7cc5f6ad23f7c30/out/select_stream-e7cc5f6ad23f7c30" "$SEL" 50 8 "$OUT/select-main.log" 60

# Harder stress: 16 burners, pinned to 2 cores, 16 test threads, lib set 20 runs each
export RUST_TEST_THREADS=16
EXACT=0 taskset -c 0,1 bash "$ST" "$MAIN/369152395a8f6bcb/out/esuyo_tsdb-369152395a8f6bcb" "$LIB6" 20 16 "$OUT/lib-main-hard.log" 90
EXACT=0 taskset -c 0,1 bash "$ST" "$FIX/369152395a8f6bcb/out/esuyo_tsdb-369152395a8f6bcb"  "$LIB6" 20 16 "$OUT/lib-fix-hard.log"  90
unset RUST_TEST_THREADS

echo "=== MATRIX END $(date -u +%FT%TZ) ==="
grep -H SUMMARY "$OUT"/*.log
