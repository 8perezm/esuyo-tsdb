#!/bin/bash
# Run COUNT sequential probes. Args: BASEDIR PREFIX BIN FIRST COUNT SECS BASE0
set -u
BASEDIR="$1"; PREFIX="$2"; BIN="$3"; FIRST="$4"; COUNT="$5"; SECS="$6"; BASE0="$7"
mkdir -p "$BASEDIR/logs"
OUT="$BASEDIR/logs/batch-$PREFIX.txt"
for i in $(seq "$FIRST" $((FIRST+COUNT-1))); do
  BASE=$((BASE0 + (i-FIRST)*6))
  echo "=== RUN $i base=$BASE $(date -u +%H:%M:%S)" >> "$OUT"
  bash "$BASEDIR/src/scripts/review_raft_fatal/run_probe.sh" "$BASEDIR" "${PREFIX}${i}" "$BIN" "$BASE" "$SECS" >> "$OUT" 2>&1
  echo "=== END $i $(date -u +%H:%M:%S)" >> "$OUT"
  # delete this run's node data dirs; keep the small node logs
  find "$BASEDIR/runs/${PREFIX}${i}" -maxdepth 1 -type d -name 'node*' -exec rm -rf {} + 2>/dev/null || true
done
echo "BATCH_DONE $PREFIX" >> "$OUT"
