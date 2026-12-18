#!/usr/bin/env bash
# Two full suites on server with suite slot. Logs to logs/full1.log, logs/full2.log.
set +e
W=$HOME/bench/wt-review-constraints4-srv
SRC=$W/src; TGT=$W/target; LOG=$W/logs
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$TGT"
cd "$SRC" || exit 9
del_exec() { find "$TGT/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null; }
for N in 1 2; do
  echo "=== FULL SUITE $N START $(date -u +%FT%TZ) ===" | tee "$LOG/full$N.log"
  # WAIT for a suite slot (blocking up to 5400 s) per leader rule.
  exec 9>"$HOME/bench/suite-slot-1.lock"
  if ! flock -n 9; then
    exec 9>&-
    exec 9>"$HOME/bench/suite-slot-2.lock"
    if ! flock -n 9; then
      exec 9>&-
      exec 9>"$HOME/bench/suite-slot-1.lock"
      flock -w 5400 9 || { echo "slot wait timed out" | tee -a "$LOG/full$N.log"; }
      echo "slot 1 acquired after wait $(date -u +%FT%TZ)" | tee -a "$LOG/full$N.log"
    else
      echo "slot 2 acquired $(date -u +%FT%TZ)" | tee -a "$LOG/full$N.log"
    fi
  else
    echo "slot 1 acquired $(date -u +%FT%TZ)" | tee -a "$LOG/full$N.log"
  fi
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2700 cargo test --all-features --no-fail-fast >>"$LOG/full$N.log" 2>&1
  echo "FULL${N}_RC=$? $(date -u +%FT%TZ)" | tee -a "$LOG/full$N.log"
  del_exec
  exec 9>&-   # release slot
done
echo "FULL_SUITES_DONE $(date -u +%FT%TZ)" > "$LOG/FULL_DONE"
