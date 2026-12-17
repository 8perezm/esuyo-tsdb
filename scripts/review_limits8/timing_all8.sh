#!/bin/bash
# 5 alternations round2 vs main, laptop, release vs release, under quiet.
set -u
B=$HOME/bench
S=$B/wt-review-limits-batch2/src/scripts/review_limits8
F=$B/lb8-fixed-server
M=$B/lb8-main-server
LOG=$B/lb8-timing.txt
: > "$LOG"
for spec in "F1 $F 21720" "M1 $M 21721" "F2 $F 21720" "M2 $M 21721" \
            "F3 $F 21720" "M3 $M 21721" "F4 $F 21720" "M4 $M 21721" \
            "F5 $F 21720" "M5 $M 21721"; do
  set -- $spec
  label=$1 bin=$2 port=$3
  if pgrep -f 'bench/run/quiet' >/dev/null; then
    echo "SKIP $label: another quiet is running" | tee -a "$LOG"
    continue
  fi
  echo "=== $label load_start=$(cut -d' ' -f1-3 /proc/loadavg) ===" | tee -a "$LOG"
  timeout 300 bash "$S/timing_run.sh" "$bin" "$label" "$port" 2>&1 | \
    tee -a "$LOG" | grep -E 'autocommit|multirow|executemany|copy_5m|load=|FAILED|SERVER_KILLED'
done
echo TIMING_ALL8_DONE | tee -a "$LOG"
