#!/bin/bash
D="$HOME/bench/wt-review-fuzz-sql3-srv"
BIN="$D/src/target/release/esuyo-server"
timeout 900 "$BIN" --data-dir :memory: --listen 127.0.0.1:19813 \
  --auth trust --user esuyo > "$D/probe_srv2.log" 2>&1 &
PID=$!
sleep 3
PYTHONPATH="$HOME/bench/pyclient:$D/src/scripts" timeout 600 \
  python3 "$D/src/scripts/review_fuzz_sql3/probes3b.py" 19810 19813 "$D/probes3b.out" \
  > "$D/probes3b.log" 2>&1
echo "PROBES3B_RC=$?" >> "$D/probes3b.log"
kill -TERM "$PID" 2>/dev/null; sleep 1; kill -9 "$PID" 2>/dev/null
echo PROBES3B_DONE >> "$D/probes3b.log"
