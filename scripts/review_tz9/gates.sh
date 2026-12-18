#!/bin/bash
# review-tz8 gates on dev-02: fmt, clippy -D, targeted x3, full suite x2 (slot).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
BASE=$HOME/bench/wt-review-tz8-srv
LOG=$BASE/log
mkdir -p "$LOG"
cd "$BASE" || exit 1
C="flock -s -w 3600 $HOME/bench/bench.lock timeout 3600 cargo"
ST=$LOG/gates_status.log
echo "GATES_START $(date -u)" > "$ST"
uptime >> "$ST"

echo "FMT $(date -u)" >> "$ST"
$C fmt --check >"$LOG/fmt.log" 2>&1; echo "FMT_RC=$?" >> "$ST"
echo "CLIPPY $(date -u)" >> "$ST"
$C clippy --all-features --all-targets -- -D warnings >"$LOG/clippy.log" 2>&1; echo "CLIPPY_RC=$?" >> "$ST"

TARGETS="sql_timezones tz6_fixes extract_fastpath pg_protocol roles transactions_pg"
for i in 1 2 3; do
  for t in $TARGETS; do
    $C test --all-features --test "$t" >"$LOG/targeted_${i}_${t}.log" 2>&1
    rc=$?
    line=$(grep -h '^test result:' "$LOG/targeted_${i}_${t}.log" 2>/dev/null | tail -1)
    echo "T${i}_${t}_RC=$rc | $line" >> "$ST"
  done
done
find "$BASE/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true

acquire_slot() {
  for N in 1 2; do
    exec 9>"$HOME/bench/suite-slot-$N.lock"
    if flock -n 9; then echo "SUITE_SLOT=$N $(date -u)" >> "$ST"; return 0; fi
  done
  exec 9>"$HOME/bench/suite-slot-1.lock"
  flock -x -w 5400 9 || return 1
  echo "SUITE_SLOT=1-waited $(date -u)" >> "$ST"
}

for i in 1 2; do
  echo "FULL${i}_UPTIME $(date -u)" >> "$ST"
  uptime >> "$ST"
  acquire_slot || { echo "FULL${i}_NOSLOT" >> "$ST"; break; }
  s=$(date +%s)
  $C test --all-features --no-fail-fast >"$LOG/full_${i}.log" 2>&1
  rc=$?
  e=$(date +%s)
  sums=$(grep -h '^test result:' "$LOG/full_${i}.log" 2>/dev/null | awk -F'[ ;]' '{p+=$4; f+=$6; ig+=$8; n++} END{printf "binaries=%d passed=%d failed=%d ignored=%d", n, p, f, ig}')
  echo "FULL${i}_RC=$rc ${sums} secs=$((e-s)) $(date -u)" >> "$ST"
  echo "FULL${i}_RESULTLINES" >> "$ST"
  grep -h '^test result:' "$LOG/full_${i}.log" 2>/dev/null | sort | uniq -c >> "$ST"
  grep -hE 'FAILED|panicked' "$LOG/full_${i}.log" 2>/dev/null | head -30 >> "$ST"
  exec 9>&-
  find "$BASE/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
done
echo "GATES_DONE $(date -u)" >> "$ST"
