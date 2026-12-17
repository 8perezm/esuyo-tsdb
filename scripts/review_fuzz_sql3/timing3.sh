#!/bin/bash
B="$HOME/bench/wt-review-fuzz-sql3"
S="$B/src/scripts/review_fuzz_sql3"
NEW=/dev/shm/wt-review-fuzz-sql3-target/release/esuyo-server
OLD="$HOME/bench/review-int14/esuyo-server"
export PYTHONPATH="$HOME/bench/pyclient"
PORT=19820
echo "TIMING_START $(date -u)" > "$B/timing3.out"
for pass in 1 2 3 4 5; do
  for side in new old; do
    if [ "$side" = new ]; then BIN=$NEW; else BIN=$OLD; fi
    TAG="r3-p$pass-$side"
    echo "RUN $TAG $(date -u)" >> "$B/timing3.out"
    "$HOME/bench/run/quiet" timeout 520 python3 "$S/bench3.py" "$BIN" "$PORT" "$TAG" >> "$B/timing3.out" 2>&1
    echo "DONE $TAG rc=$? $(date -u)" >> "$B/timing3.out"
  done
done
echo TIMING_ALL_DONE >> "$B/timing3.out"
