#!/bin/bash
# A/B timing on the laptop under ~/bench/run/quiet.
# Usage: timing4.sh <alts> <tagprefix> [shapes-comma-list]
set -u
B="$HOME/bench/wt-review-fuzz-sql4"
S="$B/src/scripts/review_fuzz_sql4"
NEW=/dev/shm/wt-review-fuzz-sql4-target/release/esuyo-server
OLD="$HOME/bench/review-int14/esuyo-server"
ALTS="${1:-5}"
PREF="${2:-r4}"
SHAPES="${3:-all}"
export PYTHONPATH="$HOME/bench/pyclient"
PORT=20220
OUTF="$B/timing_${PREF}.out"
echo "TIMING4_START $(date -u) alts=$ALTS shapes=$SHAPES" > "$OUTF"
for pass in $(seq 1 "$ALTS"); do
  for side in new old; do
    if [ "$side" = new ]; then BIN=$NEW; else BIN=$OLD; fi
    TAG="${PREF}-p${pass}-${side}"
    echo "RUN $TAG $(date -u)" >> "$OUTF"
    if [ "$SHAPES" = all ]; then
      "$HOME/bench/run/quiet" timeout 560 python3 "$S/bench4.py" "$BIN" "$PORT" "$TAG" >> "$OUTF" 2>&1
    else
      "$HOME/bench/run/quiet" timeout 560 python3 "$S/bench4.py" "$BIN" "$PORT" "$TAG" "$SHAPES" >> "$OUTF" 2>&1
    fi
    echo "DONE $TAG rc=$? $(date -u)" >> "$OUTF"
  done
done
echo "TIMING4_ALL_DONE $(date -u)" >> "$OUTF"
