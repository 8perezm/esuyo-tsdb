#!/usr/bin/env bash
set -u
cd "$HOME/bench/wt-review-tz4/scripts/review_tz4"
export PYTHONPATH="$HOME/bench/pyclient"
timeout 600 python3 probe_clients.py > "$HOME/bench/wt-review-tz4/logs/probe_clients.log" 2>&1
echo "CLIENTS EXIT=$?"
tail -40 "$HOME/bench/wt-review-tz4/logs/probe_clients.log"
