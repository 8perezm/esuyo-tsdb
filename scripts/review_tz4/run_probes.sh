#!/usr/bin/env bash
set -u
cd "$HOME/bench/wt-review-tz4/scripts/review_tz4"
export PYTHONPATH="$HOME/bench/pyclient"
LOG="$HOME/bench/wt-review-tz4/logs"
for p in probe_verify probe_grid probe_new2 probe_follow probe_controls probe_tz2025b; do
  ( timeout 900 python3 "$p.py" > "$LOG/$p.log" 2>&1; echo "$p EXIT=$?" >> "$LOG/exit.log" ) &
done
wait
echo "ALL_PROBES_DONE"
grep EXIT "$LOG/exit.log"
for p in probe_verify probe_grid probe_new2 probe_follow probe_controls probe_tz2025b; do
  echo "=== $p summary ==="
  grep -E 'SUMMARY|GRID total|SPECIAL fails|PASS=|FAIL [A-Za-z0-9_]+ ::' "$LOG/$p.log" | tail -15
done
