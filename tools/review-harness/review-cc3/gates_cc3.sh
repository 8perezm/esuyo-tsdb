#!/bin/bash
# review-cc3 gates on dev-02: fmt, clippy -D warnings, targeted x3, full x2.
# Every cargo command under the shared bench lock; full suites in suite slots.
set -u
ROOT="$HOME/bench/wt-review-cc3-srv"
SRC="$ROOT/src"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" \
  CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$SRC" || exit 2
summary="$ROOT/gates-summary.log"
: > "$summary"
echo "GATES_START $(date -u +%FT%TZ) load=$(uptime | sed -E 's/.*average: ([0-9.]+),.*/\1/')" >> "$summary"

flock -s -w 3600 "$HOME/bench/bench.lock" timeout 300 cargo fmt --check > "$ROOT/fmt.log" 2>&1
echo "FMT_RC=$?" | tee -a "$summary"

flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo clippy --all-features --all-targets -- -D warnings > "$ROOT/clippy.log" 2>&1
echo "CLIPPY_RC=$? $(tail -1 "$ROOT/clippy.log")" | tee -a "$summary"

for r in 1 2 3; do
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1200 cargo test --all-features \
    --test constraints --test transactions_repl --test transactions_pg \
    --test compression_sql --test keyed_replication --test raft_cluster --test schema_alter \
    > "$ROOT/targeted-$r.log" 2>&1
  trc=$?
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo test --all-features --lib explicit_tx \
    > "$ROOT/targeted-lib-$r.log" 2>&1
  lrc=$?
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo test --all-features --lib compress \
    > "$ROOT/targeted-compress-lib-$r.log" 2>&1
  crc=$?
  ok=$(grep -h '^test result: ok' "$ROOT/targeted-$r.log" | awk '{s+=$4} END{print s+0}')
  fail=$(grep -h '^test result: FAILED' "$ROOT/targeted-$r.log" | awk '{s+=$6} END{print s+0}')
  libok=$(grep '^test result: ok' "$ROOT/targeted-lib-$r.log" | tail -1)
  compok=$(grep '^test result: ok' "$ROOT/targeted-compress-lib-$r.log" | tail -1)
  echo "TARGETED round=$r rc=$trc lib_rc=$lrc compress_lib_rc=$crc int_ok=$ok int_fail=$fail lib=$libok compress=$compok" \
    | tee -a "$summary"
done

for run in 1 2; do
  u=$(uptime | sed -E 's/.*load average: ([0-9.]+),.*/\1/')
  if ! awk -v u="$u" 'BEGIN { exit !(u < 40) }'; then
    echo "SUITE $run LOAD=$u abort" | tee -a "$summary"; break
  fi
  slot=0
  for N in 1 2 3; do
    exec 9>"$HOME/bench/suite-slot-$N.lock"
    if flock -n 9; then slot=$N; break; fi
    exec 9>&-
  done
  if [ "$slot" -eq 0 ]; then
    echo "SUITE $run waiting for slot $(date -u +%FT%TZ)" | tee -a "$summary"
    for N in 1 2 3; do
      exec 9>"$HOME/bench/suite-slot-$N.lock"
      if flock -w 5400 9; then slot=$N; break; fi
      exec 9>&-
    done
  fi
  echo "SUITE $run slot=$slot load=$u start=$(date -u +%FT%TZ)" | tee -a "$summary"
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3600 cargo test --all-features --no-fail-fast \
    > "$ROOT/suite-$run.log" 2>&1
  rc=$?
  exec 9>&-
  ok=$(grep -h '^test result:' "$ROOT/suite-$run.log" | awk '{s+=$4} END{print s+0}')
  fail=$(grep -h '^test result: FAILED' "$ROOT/suite-$run.log" | awk '{s+=$6} END{print s+0}')
  ign=$(grep -h '^test result:' "$ROOT/suite-$run.log" | awk '{s+=$8} END{print s+0}')
  bins=$(grep -hc '^test result:' "$ROOT/suite-$run.log")
  flist=$(grep '^    ' "$ROOT/suite-$run.log" | grep -E '^    [a-zA-Z0-9_:]+$' | sort -u | tr '\n' ' ')
  echo "SUITE $run rc=$rc passed=$ok failed=$fail ignored=$ign binaries=$bins failures=$flist" | tee -a "$summary"
done
echo "GATES_DONE $(date -u +%FT%TZ)" | tee -a "$summary"
touch "$ROOT/gates-cc3.done"
