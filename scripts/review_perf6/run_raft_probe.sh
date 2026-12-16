#!/bin/bash
# $1 scenario, $2 rounds, $3 N
cd "$HOME/bench/wt-review-perf6-srv" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN="$HOME/bench/wt-review-perf6-srv/target/debug/esuyo-server"
SC="$1" ROUNDS="$2" N="$3" timeout 3000 \
  python3 -u scripts/review_perf6/raft_order_probe.py "runs/rp-$SC" \
  > "review-logs/rp-$SC.log" 2>&1
echo "RP_$1_EXIT=$?" >> review-logs/races-driver.log
touch "review-logs/RP_$1_DONE"
