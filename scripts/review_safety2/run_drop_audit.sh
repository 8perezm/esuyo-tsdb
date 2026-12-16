#!/bin/bash
set -u
B=$HOME/bench/wt-review-safety2
S=$B/src
export ESUYO_BIN=/dev/shm/review-safety2-target/release/esuyo-server
export PYTHONPATH="$HOME/bench/pyclient:$S/scripts/review_durability:$S/scripts/review_safety2"
export PORT_OFF=25
LOG=$B/dropaudit.log
SUM=$B/dropaudit.summary
rm -f "$SUM" "$LOG" "$B/dropaudit.done"
exec >"$LOG" 2>&1
echo "DROPAUDIT START $(date -u) PORT_OFF=25"
cd "$S/scripts/review_safety2" || exit 90
run() {
  mode=$1; cuts=$2; seed=$3; extra=${4:-}
  echo "=== $mode cuts=$cuts seed=$seed $(date -u) ==="
  timeout 1500 python3 drop_audit.py --mode "$mode" --work "$B/da-$mode-$seed" \
      --cuts "$cuts" --seed "$seed" $extra 2>&1 | tail -60
  rc=${PIPESTATUS[0]}
  echo "mode=$mode cuts=$cuts seed=$seed rc=$rc $(date -u)" >> "$SUM"
  echo "=== done $mode rc=$rc ==="
}
run kill 30 4242
run txdrop 12 5151
run power 50 6262 --monotonic
run power 50 7373
run replica 8 8484
run raft 8 9595
echo "DROPAUDIT END $(date -u)"
echo 1 > "$B/dropaudit.done"
