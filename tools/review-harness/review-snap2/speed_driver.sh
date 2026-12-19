#!/bin/bash
# Three quiet chunks of 3 runs each = 7 alternations + main/main control.
set -x
L=/home/agent/bench/wt-review-snap2-lap
O=$L/speed.jsonl
B=$L/esuyo-branch-d3
M=$L/esuyo-pristine-d3
rm -f "$O"
cd "$L"
~/bench/run/quiet python3 speed_review.py --branch-bin "$B" --main-bin "$M" --out "$O" \
    --seq branch,main,branch --start 0 >> speed.log 2>&1
echo CHUNK1_RC=$? >> speed.log
~/bench/run/quiet python3 speed_review.py --branch-bin "$B" --main-bin "$M" --out "$O" \
    --seq main,branch,main --start 3 >> speed.log 2>&1
echo CHUNK2_RC=$? >> speed.log
~/bench/run/quiet python3 speed_review.py --branch-bin "$B" --main-bin "$M" --out "$O" \
    --seq branch,main,main --start 6 >> speed.log 2>&1
echo CHUNK3_RC=$? >> speed.log
echo SPEED_DRIVER_DONE >> speed.log
