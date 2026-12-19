#!/bin/bash
# review_ss1: dev-02 variant of loops.sh / loops_all.sh (tree wt-review-ss1-srv).
set -u
B=~/bench
WD=$B/wt-review-ss1-srv
TGT=$WD/target
TAG=$1; NAME=$2; TEST=$3; N=$4; BURN=${5:-0}
LOG=$WD/loop-$TAG.log
BIN=$(find "$TGT/debug/build/esuyo-tsdb" -maxdepth 3 -type f -executable -name "$NAME-*" 2>/dev/null | head -1)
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
