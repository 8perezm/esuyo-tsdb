#!/bin/bash
# Detached race matrix for review/perf6. All ports are the harness ones
# (19850-19860). Writes a DONE marker when finished.
cd "$HOME/bench/wt-review-perf6-srv" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN="$HOME/bench/wt-review-perf6-srv/target/debug/esuyo-server"
H=scripts/review_perf6/race_harness.py
run() {
  name=$1; mode=$2; kind=$3; rounds=$4; n=$5; dl=$6; extra=$7
  echo "START $name $(date -u)" >> review-logs/races-driver.log
  ROUNDS=$rounds ONLY_KIND=$kind N=$n JOIN_DEADLINE=$dl timeout 2400 \
    python3 -u $H "$mode" "runs/$name" > "review-logs/$name.log" 2>&1
  echo "$name EXIT=$? $(date -u)" >> review-logs/races-driver.log
}
# manual kind3, 60 rounds (k4 under CPU load already passed 20/20)
run m3-60b manual 3 60 500 180 no-load
# Raft k2 and k3, 30 rounds each
run r2-30b raft 2 30 500 180 raft
run r3-30b raft 3 30 500 180 raft
touch review-logs/RACES_DONE
