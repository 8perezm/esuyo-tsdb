#!/bin/bash
# Run one workload's alternation series under the laptop's quiet wrapper.
set -u
W=$1
cd ~/bench/wt-review-tz9-lap || exit 9
export PYTHONPATH=$HOME/bench/pyclient
export SPEED_OUT=$HOME/bench/wt-review-tz9-lap/speed9_results.jsonl
export ES_BRANCH=$HOME/bench/wt-review-tz9-lap/bin/esuyo-server-branch
export ES_MAIN=$HOME/bench/wt-review-tz9-lap/bin/esuyo-server-main
export RUN_SECS=${RUN_SECS:-8}
case "$W" in
  single_plain|point|point_ext) N=9 ;;
  *) N=7 ;;
esac
echo "=== $W N=$N $(date -u) ==="
for i in $(seq 1 $N); do
  if [ $((i % 2)) -eq 1 ]; then L=branch; else L=main; fi
  ~/bench/run/quiet python3 speed9.py "$W" "$L" "$i"
  echo "SEQ $W $i $L RC=$?"
done
# main/main control pair
for i in $(seq $((N+1)) $((N+2))); do
  ~/bench/run/quiet python3 speed9.py "$W" main "$i"
  echo "SEQ $W $i main RC=$?"
done
echo "=== $W DONE $(date -u) ==="
