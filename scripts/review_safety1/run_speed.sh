#!/bin/bash
# Review-owned release A/B speed chain (laptop, under ~/bench/run/quiet).
set -u
R="$HOME/bench/wt-review-safety1"
export PYTHONPATH="$HOME/bench/pyclient"
OLD="$HOME/bench/review-int14/esuyo-server"
NEW="/dev/shm/review-safety1-target/release/esuyo-server"
Q="$HOME/bench/run/quiet"
S="$R/src/scripts/review_safety1/speed_bench.py"
LOG="$R/logs/speed.log"
: > "$LOG"
echo "SPEED_START $(date -u) load=$(cat /proc/loadavg)" >> "$LOG"
for shape in insert1 execmany copy5m sampleby decimal_agg readload; do
  for round in 1 2 3; do
    if [ $((round % 2)) -eq 1 ]; then order="old new"; else order="new old"; fi
    for side in $order; do
      if [ "$side" = old ]; then B=$OLD; else B=$NEW; fi
      tag="spd-$shape-r$round-$side"
      echo "RUN $shape r$round $side $(date -u)" >> "$LOG"
      if [ "$shape" = insert1 ]; then
        ESUYO_BIN=$B timeout 580 $Q python3 "$HOME/bench/run/hr/bench_ab.py" "$B" standalone "$tag" 100000 >> "$LOG" 2>&1
      else
        ESUYO_BIN=$B timeout 580 $Q python3 "$S" "$shape" "$tag" >> "$LOG" 2>&1
      fi
      echo "RC=$? $(date -u)" >> "$LOG"
    done
  done
done
echo "SPEED_DONE $(date -u)" >> "$LOG"
