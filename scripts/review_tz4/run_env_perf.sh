#!/usr/bin/env bash
set -u
cd "$HOME/bench/wt-review-tz4/scripts/review_tz4"
export PYTHONPATH="$HOME/bench/pyclient"
L="$HOME/bench/wt-review-tz4/logs"
( timeout 400 python3 probe_env_restart.py > "$L/probe_env_restart.log" 2>&1; echo "ENV EXIT=$?" >> "$L/exit2.log" ) &
( N=5000000 timeout 900 python3 probe_perf5m.py > "$L/probe_perf5m.log" 2>&1; echo "PERF EXIT=$?" >> "$L/exit2.log" ) &
wait
echo "DONE"; cat "$L/exit2.log"
echo "=== ENV ==="; cat "$L/probe_env_restart.log"
echo "=== PERF ==="; grep -E 'LOAD|PERF5M|=== PERF|warm| :[0-9]|^PERF ' "$L/probe_perf5m.log" | tail -60
