#!/bin/bash
# 9 alternating timing rounds x 5 shapes x 4 binaries under quiet.
# Usage: run_timing7.sh <first-round> <last-round> <outfile>
set -u
W="$HOME/bench/wt-review-fuzz-sql7"
B0="$W/es-final"
B1="$HOME/bench/review-int14/esuyo-server"
B2="$W/es-main"
B3="$W/es-prev"
FIRST="$1"; LAST="$2"; OUT="$3"
export PYTHONPATH="$HOME/bench/pyclient"
for r in $(seq "$FIRST" "$LAST"); do
  if [ $((r % 2)) -eq 1 ]; then order="int14 main prev final"; else order="final prev main int14"; fi
  for who in $order; do
    case "$who" in
      int14) bin="$B1"; port=20910;;
      main)  bin="$B2"; port=20911;;
      prev)  bin="$B3"; port=20912;;
      final) bin="$B0"; port=20913;;
    esac
    echo "=== ROUND $r $who ($(date -u +%H:%M:%S)) ===" >> "$OUT"
    python3 "$W/timing_win7.py" "$bin" "$port" "r$r-$who" >> "$OUT" 2>&1
  done
done
echo DONE_TIMING
