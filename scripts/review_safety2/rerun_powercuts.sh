#!/bin/bash
set -u
B=$HOME/bench/wt-review-safety2; S=$B/src
export ESUYO_BIN=/dev/shm/review-safety2-target/release/esuyo-server
export PYTHONPATH="$HOME/bench/pyclient:$S/scripts/review_durability:$S/scripts/review_safety2"
export PORT_OFF=0
LOG=$B/powercuts-rerun.log; SUM=$B/powercuts-rerun.summary
rm -f "$LOG" "$SUM" "$B/powercuts-rerun.done"
exec >"$LOG" 2>&1
echo "RERUN POWERCUTS $(date -u)"
cd "$S/scripts/review_safety2" || exit 90
for seed in 808 909; do
  for model in monotonic independent; do
    flag=""; [ "$model" = monotonic ] && flag=--monotonic
    echo "=== seed $seed $model $(date -u) ==="
    python3 powerloss_keep.py --shim "$HOME/bench/run/hr/shim.so" --work "$B/plr-$seed-$model" \
       --cuts 180 --seed "$seed" $flag --prune-ok
    rc=$?; echo "seed=$seed model=$model rc=$rc $(date -u)" >> "$SUM"
  done
done
echo 1 > "$B/powercuts-rerun.done"
