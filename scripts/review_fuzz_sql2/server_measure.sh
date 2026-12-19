#!/usr/bin/env bash
# usage: server_measure.sh <server-binary> <port> <label> [extra query args]
set -u
BIN="$1"
PORT="$2"
LABEL="$3"
BASE="$HOME/bench/wt-speed-topn"
DATA="$BASE/data"
mkdir -p "$DATA"
export PYTHONPATH="$HOME/bench/pyclient"

nohup timeout 1800 "$BIN" --data-dir "$DATA" --listen "127.0.0.1:$PORT" \
  --user esuyo --auth trust --max-connections 100 --wal-sync none \
  > "$BASE/server-$LABEL.log" 2>&1 &
PID=$!
echo "$PID" > "$BASE/server-$LABEL.pid"
echo "started $LABEL pid $PID port $PORT" >&2
for i in $(seq 1 120); do
  if (echo > "/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then break; fi
  sleep 0.5
done
if ! kill -0 "$PID" 2>/dev/null; then echo "server $LABEL failed" >&2; exit 1; fi

~/bench/run/quiet python3 "$BASE/bench/measure.py" "$PORT" 3 "$LABEL"
RC=$?
kill "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
echo "server $LABEL stopped rc=$RC" >&2
exit $RC
