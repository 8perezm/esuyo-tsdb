#!/usr/bin/env bash
# Fallback timing wrapper: shared bench.lock, alternating before/after.
# usage: server_measure_s.sh <server-binary> <port> <label>
set -u
BIN="$1"
PORT="$2"
LABEL="$3"
BASE="$HOME/bench/wt-speed-topn"
DATA="${4:-$BASE/data}"
mkdir -p "$DATA"
export PYTHONPATH="$HOME/bench/pyclient"

nohup timeout 1800 "$BIN" --data-dir "$DATA" --listen "127.0.0.1:$PORT" \
  --user esuyo --auth trust --max-connections 100 --wal-sync none \
  > "$BASE/server-$LABEL.log" 2>&1 &
PID=$!
echo "$PID" > "$BASE/server-$LABEL.pid"
for i in $(seq 1 120); do
  if (echo > "/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then break; fi
  sleep 0.5
done
if ! kill -0 "$PID" 2>/dev/null; then echo "server $LABEL failed" >&2; exit 1; fi

flock -s -w 120 "$HOME/bench/bench.lock" \
  timeout 600 python3 "$BASE/bench/measure.py" "$PORT" 3 "$LABEL"
RC=$?
kill "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
echo "server $LABEL stopped rc=$RC" >&2
exit $RC
