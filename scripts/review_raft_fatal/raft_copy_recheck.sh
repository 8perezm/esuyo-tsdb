#!/bin/bash
# Focused re-measure of 3-node Raft COPY 1M: 5 alternations, quiet only.
set -u
D="$HOME/bench/wt-review-raft-fatal-lap"
B="$D/src/scripts/review_raft_fatal"
export PYTHONPATH="$HOME/bench/pyclient"
mkdir -p /dev/shm/review-raft-fatal-speed
LOG="$D/logs/raft-recheck.txt"
for i in 1 2 3 4 5; do
  for side in old new; do
    if [ "$side" = old ]; then BIN="$D/esuyo-main-vanilla"; else BIN="$D/esuyo-fixed-vanilla"; fi
    ~/bench/run/quiet env PYTHONPATH="$PYTHONPATH" python3 -u "$B/raft_copy_bench.py" \
      "$BIN" copy1m "recheck-$side-$i" >> "$LOG" 2>&1
    echo "rc_${side}_$i=$?" >> "$LOG"
  done
done
echo RECHECK_DONE >> "$LOG"
