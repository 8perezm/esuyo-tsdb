#!/bin/bash
cd "$HOME/bench/wt-review-fuzz-sql2" || exit 1
export PYTHONPATH=/home/agent/bench/pyclient
FIXED=/dev/shm/review-fuzz-sql2-target/release/esuyo-server
BASE=$HOME/bench/review-int14/esuyo-server
mkdir -p /dev/shm/bench-fixed-data /dev/shm/bench-base-data
R=${1:-3}
for i in $(seq 1 "$R"); do
  echo "=== ROUND $i FIXED ==="
  ~/bench/run/quiet python3 bench_once.py "$FIXED" /dev/shm/bench-fixed-data 19460 fixed
  echo "=== ROUND $i BASE ==="
  ~/bench/run/quiet python3 bench_once.py "$BASE" /dev/shm/bench-base-data 19461 base
done
echo AB_DONE
