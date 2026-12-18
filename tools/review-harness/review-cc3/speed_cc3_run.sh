#!/bin/bash
# review-cc3 full speed gate on the laptop. Every chunk runs under the quiet
# runner (both cargo slots held exclusively, so never alongside another gate).
set -u
ROOT="$HOME/bench/wt-review-cc3"
H="$ROOT/harness/speed_cc3.py"
OUT="/dev/shm/cc3-speed-results.jsonl"
export PYTHONPATH="$HOME/bench/pyclient"
: > "$OUT"
MAIN="$ROOT/esuyo-main"; FIX="$ROOT/esuyo-fix"
echo "SPEED_DRIVER_START $(date -u +%FT%TZ)" >> "$ROOT/speed-cc3-driver.log"
chunk() {
  local label="$1" a="$2" b="$3" rounds="$4" start="$5" extra="${6:-}"
  echo "CHUNK $label START $(date -u +%FT%TZ) load=$(uptime | sed -E 's/.*average: ([0-9.]+),.*/\1/')" >> "$ROOT/speed-cc3-driver.log"
  "$HOME/bench/run/quiet" timeout 590 python3 "$H" "$a" "$b" "$rounds" "$start" "$OUT" $extra \
    > "$ROOT/sp-$label.log" 2>&1
  echo "CHUNK $label rc=$? $(grep -E '^DONE|^round' "$ROOT/sp-$label.log" | tail -1)" >> "$ROOT/speed-cc3-driver.log"
}
chunk ab0 "$MAIN" "$FIX" 1 0
chunk ab1 "$MAIN" "$FIX" 2 1
chunk ab2 "$MAIN" "$FIX" 2 3
chunk ab3 "$MAIN" "$FIX" 2 5
chunk mm "$MAIN" "$MAIN" 2 90 --control
echo "SPEED_DRIVER_DONE $(date -u +%FT%TZ) lines=$(wc -l < "$OUT")" >> "$ROOT/speed-cc3-driver.log"
touch "$ROOT/speed-cc3.done"
