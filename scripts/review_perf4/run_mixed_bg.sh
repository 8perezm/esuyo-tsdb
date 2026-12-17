#!/bin/bash
# Background driver: mixed-rotation race batches (standalone, manual, raft).
# DESTDIR/BINROOT/OUTLOG via env so the same script runs on server or laptop.
cd "${SRC:-$HOME/bench/wt-review-perf4/src}" || exit 1
export PYTHONPATH=$HOME/bench/pyclient ESUYO_BIN="${BINROOT:-$HOME/bench/wt-review-perf4/esuyo-server}" JOIN_DEADLINE="${JOIN_DEADLINE:-45}"
OUT="${OUTLOG:-/dev/shm/perf4-work/mixed.log}"
W="${WORKROOT:-/dev/shm/perf4-work}"
echo "=== standalone mixed 64 ===" >> "$OUT"
ROUNDS=64 N=15000 timeout 3000 python3 -u scripts/review_perf4/race_harness.py standalone "$W/race-mix2-sa" >> "$OUT" 2>&1
echo "=== manual mixed 32 ===" >> "$OUT"
ROUNDS=32 N=10000 timeout 3000 python3 -u scripts/review_perf4/race_harness.py manual "$W/race-mix2-man" >> "$OUT" 2>&1
echo "=== raft mixed 24 ===" >> "$OUT"
ROUNDS=24 N=6000 timeout 3000 python3 -u scripts/review_perf4/race_harness.py raft "$W/race-mix2-raft" >> "$OUT" 2>&1
echo "=== ALL MIXED DONE ===" >> "$OUT"
