#!/bin/bash
# Finish review-snap2 speed: runs 7 and 8 are the mandatory main/main control
# (identical binary measured twice).  Hold the `quiet` slots ONCE for both runs
# so we do not lose them between runs.  Strict load1 < 2 precheck; speed_review.py
# rechecks load at actual start (after slots acquired) and refuses if >= 2.
set -x
L=$HOME/bench/wt-review-snap2-lap
B=$L/esuyo-branch-d3
M=$L/esuyo-pristine-d3
OUT=$L/speed.jsonl
LOG=$L/speed-control.log
DEADLINE=$(( $(date +%s) + 2580 ))   # 43 min hard cap -> ~08:15 UTC

have_both() {
  python3 - "$OUT" <<'PY'
import json,sys
have=set()
for l in open(sys.argv[1]):
    try: d=json.loads(l)
    except Exception: continue
    if "workload" in d: have.add(d["run"])
raise SystemExit(0 if {7,8} <= have else 1)
PY
}

while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  if have_both; then echo ALL_SPEED_CONTROL_DONE; exit 0; fi
  LD=$(python3 -c 'import os;print(os.getloadavg()[0])')
  OK=$(python3 -c "import sys;print(1 if float('$LD')<2 else 0)")
  if [ "$OK" != 1 ]; then
    echo "WAIT_LOAD current=$LD need<2 $(date -u +%H:%M:%S)"
    sleep 20
    continue
  fi
  echo "LAUNCH both control runs load1=$LD $(date -u +%H:%M:%S)"
  timeout 2700 ~/bench/run/quiet bash -c \
    "cd $L && python3 speed_review.py --branch-bin $B --main-bin $M --out $OUT --seq main --start 7 ; \
     cd $L && python3 speed_review.py --branch-bin $B --main-bin $M --out $OUT --seq main --start 8" \
    >> "$LOG" 2>&1
  echo "QUIET_RETURN_RC=$? $(date -u +%H:%M:%S)"
done
echo SPEED_CONTROL_DEADLINE
