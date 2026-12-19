#!/usr/bin/env bash
# Server-side burner stress for the remaining baselines (bishop note 01:16 UTC:
# burners only on the server). Binaries were built on the laptop with the
# standard env and copied over; they are self-contained libtest executables.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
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
echo "=== SERVER STRESS START $(date -u +%FT%TZ) ==="
EXACT=0 bash "$ST" "$B/lib-main" "$LIB6" 100 8 "$OUT/lib-main.log" 90
EXACT=0 bash "$ST" "$B/lib-fix"  "$LIB6" 100 8 "$OUT/lib-fix.log"  90
EXACT=1 bash "$ST" "$B/indexes-main" "$IDX" 100 8 "$OUT/indexes-main.log" 60
EXACT=1 bash "$ST" "$B/indexes-fix"  "$IDX" 100 8 "$OUT/indexes-fix.log"  60
EXACT=1 bash "$ST" "$B/select-main" "$SEL" 50 8 "$OUT/select-main.log" 60

export RUST_TEST_THREADS=16
EXACT=0 taskset -c 0,1 bash "$ST" "$B/lib-main" "$LIB6" 20 16 "$OUT/lib-main-hard.log" 120
EXACT=0 taskset -c 0,1 bash "$ST" "$B/lib-fix"  "$LIB6" 20 16 "$OUT/lib-fix-hard.log"  120
unset RUST_TEST_THREADS

echo "=== SERVER STRESS END $(date -u +%FT%TZ) ==="
grep -H SUMMARY "$OUT"/*.log
