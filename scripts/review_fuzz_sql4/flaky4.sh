#!/bin/bash
# 30 isolated runs + 10 parallel-load runs of each formerly flaky test.
set -u
D="$HOME/bench/wt-review-fuzz-sql4-srv"
cd "$D/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=2
T1='replay_end_checkpoint_does_not_synced_past_queued_seal_record'
T2='server_tests::snapshot_carries_index_definitions'
run_one() {
  local tag=$1 test=$2 name=$3
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 240 \
    cargo test --all-features --test "$test" "$name" -- --exact --test-threads=1 \
    > "$D/flaky_${tag}.log" 2>&1
  echo $? > "$D/flaky_${tag}.rc"
}
summarize() {
  local pref=$1 passes=0 fails=0 other=0
  for f in "$D"/flaky_${pref}_*.log; do
    if grep -q 'test result: ok' "$f"; then passes=$((passes+1));
    elif grep -q 'test result: FAILED' "$f"; then fails=$((fails+1));
    else other=$((other+1)); fi
  done
  echo "$pref PASS=$passes FAIL=$fails OTHER=$other"
}
{
echo "FLAKY4_START $(date -u)"
# --- isolated: 30 runs each, 6 at a time ---
for phase in t1 t2; do
  if [ "$phase" = t1 ]; then TEST=repl_apply; NAME=$T1; else TEST=indexes; NAME=$T2; fi
  for round in $(seq 1 5); do
    for k in $(seq 1 6); do
      i=$(( (round-1)*6 + k ))
      run_one "${phase}_iso_$i" "$TEST" "$NAME" &
    done
    wait
  done
  summarize "${phase}_iso"
done
# --- parallel load: 10 rounds, both tests at once (plus a scan query load) ---
for round in $(seq 1 10); do
  run_one "t1_par_$round" repl_apply "$T1" &
  run_one "t2_par_$round" indexes "$T2" &
  wait
done
summarize t1_par
summarize t2_par
find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo "FLAKY4_DONE $(date -u)"
} > "$D/flaky4.out" 2>&1
