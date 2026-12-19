#!/bin/bash
# review_ss1 speed: 7 alternations per workload under ~/bench/run/quiet,
# fixed review binary vs byte-exact pristine 7491fff, plus A/A control.
set -u
B=~/bench
FIX=/dev/shm/review-ss1-lap-target/release/esuyo-server
PRIS=$B/review-ss1-pristine-lap/esuyo-pristine
LOGD=$B/wt-review-ss1-lap
export PYTHONPATH=$B/pyclient
mkdir -p "$LOGD"
for W in insert1 insertmulti executemany copy pointselect aggregate selectunderwrites; do
  echo "SPEED $W start=$(date -u)" | tee "$LOGD/speed-$W.driver"
  $B/run/quiet python3 $B/speed_ab2_review_ss1.py "$FIX" "$PRIS" "$W" 6 fixed pristine \
    >> "$LOGD/speed-$W.log" 2>&1
  echo "SPEED $W rc=$? end=$(date -u)" | tee -a "$LOGD/speed-$W.driver"
  grep -E '^RESULT|^MEDIAN' "$LOGD/speed-$W.log" | tail -3 | tee -a "$LOGD/speed-$W.driver"
done
echo "CONTROL (pristine vs itself, insert1) start=$(date -u)" | tee "$LOGD/speed-control.driver"
$B/run/quiet python3 $B/speed_ab2_review_ss1.py "$PRIS" "$PRIS" insert1 6 pristineA pristineB \
  >> "$LOGD/speed-control.log" 2>&1
echo "CONTROL rc=$? end=$(date -u)" | tee -a "$LOGD/speed-control.driver"
grep -E '^RESULT' "$LOGD/speed-control.log" | tail -1 | tee -a "$LOGD/speed-control.driver"
