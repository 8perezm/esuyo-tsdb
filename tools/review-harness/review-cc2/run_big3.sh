#!/bin/bash
# Three independent 60-cycle big-proof runs on a QUIET dev-03.
# Checks uptime < 2 before each run (aborts otherwise), records the value.
set -u
ROOT="$HOME/bench/wt-review-cc2"
BIN="${1:-$ROOT/esuyo-fixed-debug}"
LABEL="${2:-fixed}"
export PYTHONPATH="$HOME/bench/pyclient"
for i in 1 2 3; do
  up=$(uptime | sed -E 's/.*load average: ([0-9.]+),.*/\1/')
  echo "RUN $LABEL $i start $(date -u +%FT%TZ) load=$up" | tee "$ROOT/big3-$LABEL.log" -a
  awk -v u="$up" 'BEGIN { exit !(u < 2.0) }' || { echo "LOAD_NOT_QUIET abort" | tee -a "$ROOT/big3-$LABEL.log"; exit 2; }
  timeout 600 python3 "$ROOT/harness/big_proof2.py" --binary "$BIN" \
    --out "$ROOT/big3-$LABEL-$i" --cycles 60 --seconds 240 \
    > "$ROOT/big3-$LABEL-$i.log" 2>&1
  rc=$?
  echo "RUN $LABEL $i rc=$rc $(grep -E '^RESULT|N cycles|sym_identical|SUMMARY' "$ROOT/big3-$LABEL-$i.log" | tail -3 | tr '\n' ' ')" | tee -a "$ROOT/big3-$LABEL.log"
done
echo "BIG3_${LABEL}_DONE=1" | tee -a "$ROOT/big3-$LABEL.log"
