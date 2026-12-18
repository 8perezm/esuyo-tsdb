#!/bin/bash
# Like speed_run.sh but with a longer per-invocation cap (brief DO.3:
# upsert measured with a longer cap). Takes the same two cargo-slot locks
# as ~/bench/run/quiet (identical serialization), only timeout differs.
# Usage: speed_run_long.sh WORKLOAD [N] [CAP_SECS]
set -u
W=$1; N=${2:-7}; CAP=${3:-2400}
LAP=$HOME/bench/wt-tz11-lap
B=$LAP/bin/esuyo-server-branch
M=$LAP/bin/esuyo-server-main
export SPEED_OUT=${SPEED_OUT:-$LAP/speed10.jsonl}
mkdir -p "$LAP/log"
echo "SPEED_RUN_LONG_START $W N=$N CAP=$CAP $(date -u)" >> "$LAP/log/speed_driver.log"
runq() {
  flock -w 3600 "$HOME/bench/slot1" flock -w 3600 "$HOME/bench/slot2" timeout "$CAP" "$@"
}
for i in $(seq 1 "$N"); do
  if (( i % 2 == 1 )); then bin=$B; lab=branch; else bin=$M; lab=main; fi
  runq python3 "$LAP/speed10.py" "$bin" "$lab" "$i" "$W" \
      >> "$LAP/log/speed_${W}.log" 2>&1
  echo "$W rep$i $lab rc=$? $(date -u +%H:%M:%S)" >> "$LAP/log/speed_driver.log"
done
for s in 100 101; do
  runq python3 "$LAP/speed10.py" "$M" "mainctl" "$s" "$W" \
      >> "$LAP/log/speed_${W}.log" 2>&1
  echo "$W mainctl$s rc=$? $(date -u +%H:%M:%S)" >> "$LAP/log/speed_driver.log"
done
echo "SPEED_RUN_LONG_DONE $W $(date -u)" >> "$LAP/log/speed_driver.log"
