#!/bin/bash
# review_ss1: 30x determinism loops under load on dev-02.
set -u
B=~/bench
WD=$B/wt-review-ss1-srv
TAG=d2-load; N=${1:-30}; BURN=${2:-4}
LOG=$WD/loops-all-$TAG.log
: > "$LOG"
echo "LOOPS_ALL tag=$TAG N=$N burners=$BURN start=$(date -u)" | tee -a "$LOG"
run(){ echo "--- $1 / $2 ---" | tee -a "$LOG"; bash "$WD/loops_d2.sh" "$TAG-$1" "$1" "$2" "$N" "$BURN" | tee -a "$LOG"; }
run transactions_repl tx_dml_update_new_symbol_flushed_before_patch_publish
run update_replication follower_matches_after_update_restart_and_catchup
run select_stream stalled_stream_statement_timeout_frees_blocking_thread
run select_stream cancel_request_aborts_stalled_stream
run raft_membership membership_add_catchup_remove_and_remove_leader
run update_concurrency insert_during_update_scan_is_untouched_and_not_returned
run pg_protocol fuzz_garbage_connections_do_not_panic_server
echo "LOOPS_ALL end=$(date -u)" | tee -a "$LOG"
