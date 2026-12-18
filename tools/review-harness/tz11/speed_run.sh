#!/bin/bash
# Usage: speed_run.sh WORKLOAD [N_ALTERNATIONS] [BRANCH_BIN] [MAIN_BIN]
# Fixed-count alternations branch/main under run/quiet, then TWO main/main
# control runs (order-swapped identical-binary control).
set -u
W=$1; N=${2:-7}
LAP=$HOME/bench/wt-tz11-lap
B=${3:-$LAP/bin/esuyo-server-branch}
M=${4:-$LAP/bin/esuyo-server-main}
export SPEED_OUT=${SPEED_OUT:-$LAP/speed10.jsonl}
mkdir -p "$LAP/log"
echo "SPEED_RUN_START $W N=$N B=$B M=$M $(date -u)" >> "$LAP/log/speed_driver.log"
for i in $(seq 1 "$N"); do
  if (( i % 2 == 1 )); then bin=$B; lab=branch; else bin=$M; lab=main; fi
  "$HOME/bench/run/quiet" python3 "$LAP/speed10.py" "$bin" "$lab" "$i" "$W" \
      >> "$LAP/log/speed_${W}.log" 2>&1
  echo "$W rep$i $lab rc=$? $(date -u +%H:%M:%S)" >> "$LAP/log/speed_driver.log"
done
for s in 100 101; do
  "$HOME/bench/run/quiet" python3 "$LAP/speed10.py" "$M" "mainctl" "$s" "$W" \
      >> "$LAP/log/speed_${W}.log" 2>&1
  echo "$W mainctl$s rc=$? $(date -u +%H:%M:%S)" >> "$LAP/log/speed_driver.log"
done
echo "SPEED_RUN_DONE $W $(date -u)" >> "$LAP/log/speed_driver.log"
