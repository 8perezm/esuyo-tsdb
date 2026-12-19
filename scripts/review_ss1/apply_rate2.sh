#!/bin/bash
# review_ss1: reversed-order 3-node apply-rate A/B (noflush first, fixed second)
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
B=~/bench
SRC=$B/wt-review-ss1-d3
H=$SRC
NOF=$B/review-ss1-noflush-target/release/esuyo-server
FIX=$SRC/esuyo-review
LOG=$SRC/apply_rate2.log
: > "$LOG"
say(){ echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$LOG"; }
run_lane(){
  local label=$1 bin=$2
  say "launch raft lane $label bin=$bin"
  (cd "$H" && PYTHONPATH=$HOME/bench/pyclient timeout 600 python3 soak2.py \
     --lane raft --work "$B/ss1-applyrate2-$label" --bin "$bin" --minutes 5 \
     --check-every 9999 --fault-every 9999 --power-at 9999 --workers 3) >> "$LOG" 2>&1
  echo "LANE_${label}_RC=$?" | tee -a "$LOG"
  python3 - "$label" <<'PY' | tee -a "$LOG"
import json,sys,os
lab=sys.argv[1]
p=os.path.expanduser(f"~/bench/ss1-applyrate2-{lab}/summary.json")
try:
    s=json.load(open(p))
    print(f"RATE2 {lab} ops={s['ops']} elapsed={s['elapsed_s']} ops_per_s={round(s['ops']/s['elapsed_s'],2)}")
except Exception as e: print(f"RATE2 {lab} ERROR {e}")
PY
}
run_lane noflush "$NOF"
run_lane fixed "$FIX"
say "DONE apply_rate2"
