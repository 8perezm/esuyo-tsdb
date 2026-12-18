#!/bin/bash
# Fixed-count UPDATE A/B on laptop release binaries, serialized with the
# laptop's quiet wrapper (waits until no other worker's build/test runs).
set -u
cd "$HOME/bench/wt-review-tz9-lap" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
OUT="$HOME/bench/wt-review-tz9-lap/log/update_focus_driver.log"
: > "$OUT"
echo "=== UPDATE FOCUS START $(date -u) ===" >> "$OUT"

B=~/bench/wt-review-tz9-lap/bin/esuyo-server-branch
M=~/bench/wt-review-tz9-lap/bin/esuyo-server-main
SEQ=0
run_one() {
  SEQ=$((SEQ+1))
  local label=$1 bin=$2 ld
  ld=$(cut -d' ' -f1 /proc/loadavg)
  echo "SEQ=$SEQ label=$label load_start=$ld $(date -u)" >> "$OUT"
  ~/bench/run/quiet python3 update_focus.py "$bin" "$label" "$SEQ" >> "$OUT" 2>&1
  echo "SEQ=$SEQ label=$label rc=$? $(date -u)" >> "$OUT"
}
# 7 alternations, then 2 main/main controls.
for pair in 1 2 3 4 5 6 7; do
  run_one branch "$B"
  run_one main "$M"
done
run_one main-ctl "$M"
run_one main-ctl "$M"
echo "=== UPDATE FOCUS DONE $(date -u) ===" >> "$OUT"
