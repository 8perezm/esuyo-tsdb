#!/bin/bash
# review_ss1 determinism loops: run a single changed test N times directly
# from the built test binary (no cargo), optionally with a CPU burner.
# Usage: loops.sh <tag> <binary-name> <testname> <N> [burners]
set -u
B=~/bench
TAG=$1; NAME=$2; TEST=$3; N=$4; BURN=${5:-0}
TGT=$HOME/bench/wt-review-ss1-d3/target
LOG=$B/wt-review-ss1-d3/loop-$TAG.log
BIN=$(find "$TGT/debug/build/esuyo-tsdb" -maxdepth 3 -type f -executable -name "$NAME-*" 2>/dev/null | head -1)
if [ -z "$BIN" ]; then BIN=$(find "$TGT/debug/deps" -maxdepth 1 -type f -executable -name "$NAME-*" 2>/dev/null | head -1); fi
if [ -z "$BIN" ]; then echo "NO BIN for $NAME" > "$LOG"; exit 2; fi
: > "$LOG"
echo "LOOP $TAG bin=$BIN test=$TEST N=$N burners=$BURN start=$(date -u)" | tee -a "$LOG"
burners=()
for i in $(seq 1 "$BURN"); do
  python3 -c 'import time
t=time.time()
while time.time()-t<1e9: pass' >/dev/null 2>&1 &
  burners+=($!)
done
pass=0; fail=0
for i in $(seq 1 "$N"); do
  RUST_TEST_THREADS=1 timeout 180 "$BIN" "$TEST" --exact --test-threads=1 >> "$LOG" 2>&1
  if [ $? -eq 0 ]; then pass=$((pass+1)); else fail=$((fail+1)); fi
done
for p in "${burners[@]}"; do kill "$p" 2>/dev/null || true; done
wait 2>/dev/null || true
echo "RESULT $TAG pass=$pass fail=$fail N=$N end=$(date -u)" | tee -a "$LOG"
[ "$fail" -eq 0 ]
