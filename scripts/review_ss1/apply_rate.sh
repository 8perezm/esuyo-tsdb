#!/bin/bash
# review_ss1: 3-node Raft follower apply rate, fixed vs no-flush scratch,
# mixed executemany + UPDATE load. Uses the soak2 raft lane with faults
# disabled (5 min per lane), patched to review-ss1 ports 23550-23599.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
B=~/bench
SRC=$B/wt-review-ss1-d3
H=$SRC   # soak2.py + oracle.py copied here from scripts/review_ss1/soak_harness
NOF=$B/review-ss1-noflush-target/release/esuyo-server
FIX=$SRC/esuyo-review   # release binary built on laptop from this exact tree
LOG=$SRC/apply_rate.log
: > "$LOG"
say(){ echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$LOG"; }
if [ ! -x "$FIX" ]; then say "no fixed release bin"; exit 2; fi
if [ ! -x "$NOF" ]; then say "no noflush release bin"; exit 2; fi
run_lane(){
  local label=$1 bin=$2
  say "launch raft lane $label bin=$bin"
  (cd "$H" && PYTHONPATH=$HOME/bench/pyclient timeout 600 python3 soak2.py \
     --lane raft --work "$B/ss1-applyrate-$label" --bin "$bin" --minutes 5 \
     --check-every 9999 --fault-every 9999 --power-at 9999 --workers 3) \
     >> "$LOG" 2>&1
  echo "LANE_${label}_RC=$?" | tee -a "$LOG"
  python3 - "$label" <<'PY' | tee -a "$LOG"
import json,sys,os
lab=sys.argv[1]
p=os.path.expanduser(f"~/bench/ss1-applyrate-{lab}/summary.json")
try:
    s=json.load(open(p))
    print(f"RATE {lab} ops={s['ops']} elapsed={s['elapsed_s']} "
          f"ops_per_s={round(s['ops']/s['elapsed_s'],2)} faults={s['faults']} power={s['power_loss']}")
except Exception as e:
    print(f"RATE {lab} ERROR {e}")
PY
}
run_lane fixed "$FIX"
run_lane noflush "$NOF"
say "DONE apply_rate"
