#!/bin/bash
# Finish review-snap2 main/main control (run 8; run 7 already complete).
# Runs ONLY missing runs, one `quiet` hold each, and only launches `quiet` when
# both slots are currently free (nonblocking probe) so load at quiet's run start
# matches the precheck. speed_review.py still rechecks load < 2 at actual start.
set -x
L=$HOME/bench/wt-review-snap2-lap
B=$L/esuyo-branch-d3
M=$L/esuyo-pristine-d3
OUT=$L/speed.jsonl
LOG=$L/speed-control2.log
DEADLINE=$(( $(date +%s) + 1500 ))   # 25 min cap -> ~08:13 UTC

missing() {
  python3 - "$OUT" <<'PY'
import json,sys
have=set()
for l in open(sys.argv[1]):
    try: d=json.loads(l)
    except Exception: continue
    if "workload" in d: have.add(d["run"])
miss=[r for r in (7,8) if r not in have]
print(" ".join(map(str,miss)))
PY
}

slots_free() {
  exec 8>"$HOME/bench/slot1"; exec 9>"$HOME/bench/slot2"
  if flock -n 8 && flock -n 9; then flock -u 8; flock -u 9; return 0; fi
  return 1
}

while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  MISS=$(missing)
  if [ -z "$MISS" ]; then echo ALL_SPEED_CONTROL_DONE; exit 0; fi
  if ! slots_free; then echo "WAIT_SLOTS miss=$MISS $(date -u +%H:%M:%S)"; sleep 15; continue; fi
  LD=$(python3 -c 'import os;print(os.getloadavg()[0])')
  OK=$(python3 -c "import sys;print(1 if float('$LD')<2 else 0)")
  if [ "$OK" != 1 ]; then echo "WAIT_LOAD current=$LD miss=$MISS $(date -u +%H:%M:%S)"; sleep 15; continue; fi
  CMDS=""
  for R in $MISS; do
    CMDS="$CMDS cd $L && python3 speed_review.py --branch-bin $B --main-bin $M --out $OUT --seq main --start $R ;"
  done
  echo "LAUNCH miss=$MISS load1=$LD $(date -u +%H:%M:%S)"
  timeout 700 ~/bench/run/quiet bash -c "$CMDS" >> "$LOG" 2>&1
  echo "QUIET_RC=$? miss=$MISS $(date -u +%H:%M:%S)"
done
echo SPEED_CONTROL2_DEADLINE
