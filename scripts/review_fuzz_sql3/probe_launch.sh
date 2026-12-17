#!/bin/bash
D="$HOME/bench/wt-review-fuzz-sql3-srv"
BIN="$D/src/target/release/esuyo-server"
timeout 900 "$BIN" --data-dir :memory: --listen 127.0.0.1:19812 \
  --auth trust --user esuyo > "$D/probe_srv.log" 2>&1 &
PID=$!
sleep 3
PYTHONPATH="$HOME/bench/pyclient:$D/src/scripts" timeout 600 \
  python3 "$D/src/scripts/review_fuzz_sql3/probes3.py" 19810 19812 "$D/probes3.out" \
  > "$D/probes3.log" 2>&1
echo "PROBES_RC=$?" >> "$D/probes3.log"
kill -TERM "$PID" 2>/dev/null
sleep 1
kill -9 "$PID" 2>/dev/null
echo PROBES_ALL_DONE >> "$D/probes3.log"
