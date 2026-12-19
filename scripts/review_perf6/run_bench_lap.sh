#!/bin/bash
# Three old/new alternations of each timing case, under ~/bench/run/quiet.
cd "$HOME/bench/wt-review-perf6/src" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
OLD="$HOME/bench/review-int14/esuyo-server"
NEW="/dev/shm/review-perf6-rel-target/release/esuyo-server"
B="$HOME/bench/wt-review-perf6/src/scripts/review_perf6/bench_perf6.py"
LOG="$HOME/bench/wt-review-perf6/review-logs/bench.log"
for case in insert100k copy5m copyuq insertuq mixed8; do
  for pass in 1 2 3; do
    for side in old new; do
      if [ "$side" = old ]; then BIN=$OLD; else BIN=$NEW; fi
      TAG="rp6-${case}-p${pass}-${side}"
      echo "RUN case=$case pass=$pass side=$side $(date -u)" >> "$LOG"
      $HOME/bench/run/quiet timeout 540 python3 "$B" "$BIN" "$case" "$TAG" >> "$LOG" 2>&1
      echo "DONE case=$case pass=$pass side=$side rc=$?" >> "$LOG"
    done
  done
done
touch "$HOME/bench/wt-review-perf6/review-logs/BENCH_DONE"
