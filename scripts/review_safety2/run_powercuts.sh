#!/bin/bash
# Review-safety2 power-cut audit on the laptop, fresh seeds, both models.
set -u
B=$HOME/bench/wt-review-safety2
S=$B/src
export ESUYO_BIN=/dev/shm/review-safety2-target/release/esuyo-server
export PYTHONPATH="$HOME/bench/pyclient:$S/scripts/review_durability:$S/scripts/review_safety2"
SHIM=$HOME/bench/run/hr/shim.so
LOG=$B/powercuts.log
SUM=$B/powercuts.summary
DONE=$B/powercuts.done
rm -f "$DONE" "$SUM" "$LOG"
exec >"$LOG" 2>&1
echo "POWERCUTS START $(date -u) bin=$ESUYO_BIN"
cd "$S/scripts/review_safety2" || exit 90
run() {
  seed=$1; model=$2
  flag=""
  [ "$model" = monotonic ] && flag=--monotonic
  echo "=== seed $seed model $model $(date -u) ==="
  python3 powerloss_keep.py --shim "$SHIM" --work "$B/pl-$seed-$model" \
      --cuts 180 --seed "$seed" $flag --prune-ok
  rc=$?
  echo "seed=$seed model=$model rc=$rc $(date -u)" >> "$SUM"
  echo "=== done seed $seed $model rc=$rc ==="
}
run 404 monotonic
run 505 monotonic
run 606 monotonic
run 707 independent
run 808 independent
run 909 independent
echo "POWERCUTS END $(date -u)"
echo 1 > "$DONE"
