#!/bin/bash
# Review-owned durability harness chain. Runs on laptop under ~/bench.
set -u
ROOT="$HOME/bench/wt-review-safety1"
HR="$HOME/bench/run/hr"
BIN="/dev/shm/review-safety1-target/release/esuyo-server"
mkdir -p "$ROOT/hr-work" "$ROOT/logs"
export ESUYO_BIN="$BIN"
export REVIEW_ROOT="$ROOT"
export PYTHONPATH="$HOME/bench/pyclient:${PYTHONPATH:-}"
LOG="$ROOT/logs/hr-chain.log"
: > "$LOG"
step() {
  local secs="$1"; shift
  echo "START $* $(date -u)" | tee -a "$LOG"
  timeout "$secs" "$@" >> "$LOG" 2>&1
  echo "RC=$? $(date -u)" | tee -a "$LOG"
}
# A2: >=600 power cuts, seeds distinct from author's default seed 7.
step 1800 python3 "$HR/powerloss.py" --shim "$HR/shim.so" --work "$ROOT/hr-work/pl-mono-101" --cuts 300 --seed 101 --monotonic
step 1800 python3 "$HR/powerloss.py" --shim "$HR/shim.so" --work "$ROOT/hr-work/pl-mono-202" --cuts 300 --seed 202 --monotonic
step 1200 python3 "$HR/powerloss.py" --shim "$HR/shim.so" --work "$ROOT/hr-work/pl-ind-303" --cuts 200 --seed 303
# A2: 100+ kill -9 restarts across mixed write phases (9 phases x 12).
step 2400 python3 "$HR/kill9.py" --work "$ROOT/hr-work/kill9" --kills-per-phase 12 --seed 404 --phases insert,copy,update,delete,alter,seal,vacuum,truncate,dropcreate
# EIO gates incl. replica path.
step 900 python3 "$HR/eio.py" --shim "$HR/shim.so" --work "$ROOT/hr-work/eio"
step 900 python3 "$HR/eio.py" --shim "$HR/shim.so" --work "$ROOT/hr-work/eiorep" --replica
step 1200 python3 "$HR/bitrot.py" --work "$ROOT/hr-work/bitrot"
# A4: verify-data after failure injection.
step 600 python3 "$ROOT/src/scripts/review_safety1/verify_smoke_review.py"
echo "ALL_DONE $(date -u)" | tee -a "$LOG"
