#!/bin/bash
# Usage: speed_run.sh WORKLOAD [N_ALTERNATIONS]
# Runs fixed-count invocations alternately branch/main under run/quiet.
set -u
W=$1; N=${2:-7}
LAP=$HOME/bench/wt-review-tz10-lap
B=$LAP/bin/esuyo-server-branch
M=$LAP/bin/esuyo-server-main
mkdir -p "$LAP/log"
echo "SPEED_RUN_START $W N=$N $(date -u)" >> "$LAP/log/speed_driver.log"
for i in $(seq 1 "$N"); do
  if (( i % 2 == 1 )); then bin=$B; lab=branch; else bin=$M; lab=main; fi
  "$HOME/bench/run/quiet" python3 "$LAP/speed10.py" "$bin" "$lab" "$i" "$W" \
      >> "$LAP/log/speed_${W}.log" 2>&1
  echo "$W rep$i $lab rc=$? $(date -u +%H:%M:%S)" >> "$LAP/log/speed_driver.log"
done
# identical-binary control (main vs main, order swapped)
"$HOME/bench/run/quiet" python3 "$LAP/speed10.py" "$M" "mainctl" 100 "$W" \
    >> "$LAP/log/speed_${W}.log" 2>&1
echo "$W mainctl rc=$? $(date -u +%H:%M:%S)" >> "$LAP/log/speed_driver.log"
echo "SPEED_RUN_DONE $W $(date -u)" >> "$LAP/log/speed_driver.log"
