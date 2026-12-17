#!/usr/bin/env bash
# In-memory sorted-ts benchmark: each run starts a fresh :memory: engine,
# loads 10M ascending-ts rows, then times the query set.
# usage: measure_inmem.sh <server-binary> <port> <label>
set -u
BIN="$1"
PORT="$2"
LABEL="$3"
BASE="$HOME/bench/wt-speed-topn"
export PYTHONPATH="$HOME/bench/pyclient"

nohup timeout 1800 "$BIN" --data-dir :memory: --listen "127.0.0.1:$PORT" \
  --user esuyo --auth trust --max-connections 100 --wal-sync none \
  > "$BASE/server-$LABEL.log" 2>&1 &
PID=$!
echo "$PID" > "$BASE/server-$LABEL.pid"
for i in $(seq 1 120); do
  if (echo > "/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then break; fi
  sleep 0.5
done
if ! kill -0 "$PID" 2>/dev/null; then echo "server $LABEL failed" >&2; exit 1; fi

echo "loading data for $LABEL ..." >&2
python3 "$BASE/bench/gen_data.py" "$PORT" 10000000 mem > "$BASE/gen-$LABEL.log" 2>&1
if [ $? -ne 0 ]; then echo "data load failed for $LABEL" >&2; tail -20 "$BASE/gen-$LABEL.log" >&2; kill "$PID" 2>/dev/null; exit 1; fi
tail -n 2 "$BASE/gen-$LABEL.log" >&2

flock -s -w 120 "$HOME/bench/bench.lock" \
  timeout 600 python3 "$BASE/bench/measure.py" "$PORT" 3 "$LABEL"
RC=$?
kill "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
echo "server $LABEL stopped rc=$RC" >&2
exit $RC
