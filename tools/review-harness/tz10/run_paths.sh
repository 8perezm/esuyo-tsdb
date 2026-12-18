#!/bin/bash
# tz10 path A/B driver: python3 run_paths.sh <workload> <pairs>
# Alternates branch-post/main under ~/bench/run/quiet, then a main/main
# control pair (same two binaries order-swapped labels are the control).
# Binaries: ~/bench/wt-tz10-lap/bin/esuyo-server-{branch-post,main}
set -u
W=$1; PAIRS=${2:-7}
cd ~/bench/wt-tz10-lap || exit 9
export PYTHONPATH="$HOME/bench/pyclient"
B=$HOME/bench/wt-tz10-lap/bin/esuyo-server-branch-post
M=$HOME/bench/wt-tz10-lap/bin/esuyo-server-main
OUT=$HOME/bench/wt-tz10-lap/log/paths_$W.log
: >> "$OUT"
echo "=== $W pairs=$PAIRS $(date -u) ===" >> "$OUT"
run_one() {
  local seq=$1 label=$2 bin=$3
  echo "SEQ=$seq label=$label load=$(cut -d' ' -f1 /proc/loadavg) $(date -u)" >> "$OUT"
  ~/bench/run/quiet python3 ~/bench/wt-tz10-lap/paths.py "$bin" "$label" "$seq" "$W" >> "$OUT" 2>&1
  echo "SEQ=$seq label=$label rc=$? $(date -u)" >> "$OUT"
}
seq=0
for i in $(seq 1 $PAIRS); do
  seq=$((seq+1)); run_one $seq branch "$B"
  seq=$((seq+1)); run_one $seq main "$M"
done
seq=$((seq+1)); run_one $seq main-ctl "$M"
seq=$((seq+1)); run_one $seq main-ctl "$M"
echo "=== $W DONE $(date -u) ===" >> "$OUT"
cat "$OUT" | tail -5
