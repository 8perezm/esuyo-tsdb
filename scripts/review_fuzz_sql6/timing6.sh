#!/bin/bash
# One alternation of timing: run all four binaries over identical data.
# bench5.py starts and stops its own server; do NOT start one here.
# Usage: timing6.sh <round> [order...]   (default order: new main r4 old)
set -u
L="$HOME/bench/wt-review-fuzz-sql5"
R="${1:-1}"
shift || true
ORDER="$*"
[ -n "$ORDER" ] || ORDER="new main r4 old"
export PYTHONPATH="$HOME/bench/pyclient"
OUT="$L/timing-r${R}.txt"
: > "$OUT"
PORT=20556
for TAG in $ORDER; do
  case "$TAG" in
    new) BIN="$L/bins/es-new" ;;
    main) BIN="$L/bins/es-main" ;;
    r4) BIN="$L/bins/es-r4" ;;
    old) BIN="$HOME/bench/review-int14/esuyo-server" ;;
    *) echo "unknown $TAG"; exit 2 ;;
  esac
  rm -rf /dev/shm/r5work
  cp -a /dev/shm/r5data /dev/shm/r5work
  cd "$L" || exit 1
  timeout 300 python3 -u bench5.py time "$BIN" "$PORT" "r${R}-$TAG" /dev/shm/r5work > "/dev/shm/t6out-$TAG-$R.txt" 2>&1
  RC=$?
  grep '^WORKLOAD' "/dev/shm/t6out-$TAG-$R.txt" >> "$OUT"
  echo "ROUND $R TAG $TAG RC=$RC lines=$(grep -c '^WORKLOAD' "/dev/shm/t6out-$TAG-$R.txt") $(date -u +%H:%M:%S)"
  if [ $RC -ne 0 ]; then tail -5 "/dev/shm/t6out-$TAG-$R.txt"; fi
  rm -rf /dev/shm/r5work
done
echo "TIMING_ROUND_${R}_DONE lines=$(wc -l < "$OUT")"
