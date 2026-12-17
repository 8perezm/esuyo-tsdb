#!/bin/bash
# One alternation (round) of the 15-shape timing, four binaries.
# Usage: timingr6.sh <round> [order...]
set -u
L="$HOME/bench/wt-review-fuzz-sql5"
R="${1:-1}"; shift || true
ORDER="$*"; [ -n "$ORDER" ] || ORDER="new main r4 old"
export PYTHONPATH="$HOME/bench/pyclient"
OUT="$L/tr-r${R}.txt"; : > "$OUT"
PORT=20556
I=0
for TAG in $ORDER; do
  I=$((I+1))
  case "$TAG" in
    new) BIN="$L/bins/es-new" ;;
    main) BIN="$L/bins/es-main" ;;
    r4) BIN="$L/bins/es-r4" ;;
    old) BIN="$HOME/bench/review-int14/esuyo-server" ;;
  esac
  T="$((PORT+I))"
  cd "$L" || exit 1
  timeout 400 python3 -u timing7.py "$BIN" "$T" "r${R}-$TAG" > "/dev/shm/t7out-$TAG-$R.txt" 2>&1
  RC=$?
  LINES=$(grep -c '^WORKLOAD' "/dev/shm/t7out-$TAG-$R.txt" || true)
  grep '^WORKLOAD' "/dev/shm/t7out-$TAG-$R.txt" >> "$OUT"
  echo "ROUND $R TAG $TAG RC=$RC lines=$LINES $(date -u +%H:%M:%S)"
  if [ "$RC" -ne 0 ] || [ "$LINES" -lt 14 ]; then tail -8 "/dev/shm/t7out-$TAG-$R.txt"; fi
done
echo "TIMING_R${R}_DONE total=$(wc -l < "$OUT")"
