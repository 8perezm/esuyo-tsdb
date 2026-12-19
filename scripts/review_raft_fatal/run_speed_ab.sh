#!/bin/bash
# 3 alternations old(main) vs new(fixed) under ~/bench/run/quiet, laptop only.
set -u
D="$HOME/bench/wt-review-raft-fatal-lap"
B="$D/src/scripts/review_raft_fatal"
OLD="$D/esuyo-main-vanilla"
NEW="$D/esuyo-fixed-vanilla"
export PYTHONPATH="$HOME/bench/pyclient"
mkdir -p /dev/shm/review-raft-fatal-speed "$D/logs"
LOG="$D/logs/speed-ab.txt"
one() {
  label="$1"; bin="$2"
  echo "=== $label $(basename "$bin") $(date -u +%H:%M:%S)" >> "$LOG"
  for shape in insert1 copy5m; do
    ~/bench/run/quiet env PYTHONPATH="$PYTHONPATH" ESUYO_BIN="$bin" \
      python3 -u "$B/speed_bench.py" "$shape" "$label-$shape" \
      >> "$LOG" 2>&1
    echo "rc_$shape=$?" >> "$LOG"
  done
  ~/bench/run/quiet env PYTHONPATH="$PYTHONPATH" python3 -u \
    "$B/raft_copy_bench.py" "$bin" copy1m "$label-raft" >> "$LOG" 2>&1
  echo "rc_raft=$?" >> "$LOG"
}
for i in 1 2 3; do one "old$i" "$OLD"; one "new$i" "$NEW"; done
echo "SPEED_AB_DONE $(date -u +%H:%M:%S)" >> "$LOG"
