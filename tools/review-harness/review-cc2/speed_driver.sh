#!/bin/bash
# review-cc2 speed on the laptop under ~/bench/run/quiet, load <2 at start.
# 7 alternations A/B, split into two chunks (<10 min each), then main/main.
ROOT="$HOME/bench/wt-review-cc2"
MAIN="$ROOT/esuyo-main"; FIX="$ROOT/esuyo-fixed"
export PYTHONPATH="$HOME/bench/pyclient"
run_chunk() {
  local label="$1" binA="$2" binB="$3" rounds="$4" start="$5"
  echo "SPEED $label start=$(date -u +%FT%TZ) load=$(uptime | sed -E 's/.*average: ([0-9.]+),.*/\1/')" | tee -a "$ROOT/speed-driver.log"
  "$HOME/bench/run/quiet" timeout 590 python3 "$ROOT/harness/speed4.py" "$binA" "$binB" "$rounds" "$start" \
    > "$ROOT/speed-$label.log" 2>&1
  echo "SPEED $label rc=$? $(grep '^RESULT' "$ROOT/speed-$label.log" | tail -1)" | tee -a "$ROOT/speed-driver.log"
}
run_chunk ab1 "$MAIN" "$FIX" 4 0
run_chunk ab2 "$MAIN" "$FIX" 3 4
run_chunk mm1 "$MAIN" "$MAIN" 4 0
run_chunk mm2 "$MAIN" "$MAIN" 3 4
echo "SPEED_DRIVER_DONE=1" | tee -a "$ROOT/speed-driver.log"
