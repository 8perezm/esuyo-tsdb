#!/bin/bash
# review_ss1: determinism loops for the 6 changed test files.
# Usage: loops_all.sh <tag> <N> <burners>
set -u
B=~/bench
WD=$B/wt-review-ss1-d3
TAG=${1:-alone}; N=${2:-30}; BURN=${3:-0}
LOG=$WD/loops-all-$TAG.log
: > "$LOG"
echo "LOOPS_ALL tag=$TAG N=$N burners=$BURN start=$(date -u)" | tee -a "$LOG"
run(){ echo "--- $1 / $2 ---" | tee -a "$LOG"; bash "$WD/loops.sh" "$TAG-$1" "$1" "$2" "$N" "$BURN" | tee -a "$LOG"; }
run transactions_repl tx_dml_update_new_symbol_flushed_before_patch_publish
run update_replication follower_matches_after_update_restart_and_catchup
run select_stream stalled_stream_statement_timeout_frees_blocking_thread
run select_stream cancel_request_aborts_stalled_stream
run raft_membership membership_add_catchup_remove_and_remove_leader
run update_concurrency insert_during_update_scan_is_untouched_and_not_returned
run pg_protocol fuzz_garbage_connections_do_not_panic_server
echo "LOOPS_ALL end=$(date -u)" | tee -a "$LOG"
