#!/bin/bash
# usage: timing_run.sh <binary> <label> <port>
set -u
B=$HOME/bench
BIN=$1 LABEL=$2 PORT=$3
DATA=/dev/shm/lb-timing-$LABEL
PIDF=/dev/shm/lb-timing-$LABEL.pid
mkdir -p "$DATA"
if [ -f "$PIDF" ]; then
  kill "$(cat "$PIDF")" 2>/dev/null || true
  sleep 1
fi
nohup timeout 900 "$BIN" --data-dir "$DATA" --listen "127.0.0.1:$PORT" \
  --auth trust --role standalone --repl-listen off \
  > "/dev/shm/lb-timing-$LABEL.log" 2>&1 < /dev/null &
echo $! > "$PIDF"
sleep 3
if ! kill -0 "$(cat "$PIDF")" 2>/dev/null; then
  echo "SERVER_FAILED"; tail -10 "/dev/shm/lb-timing-$LABEL.log"; exit 1
fi
export PYTHONPATH="$B/pyclient"
DSN="host=127.0.0.1 port=$PORT dbname=esuyo user=esuyo"
"$B/run/quiet" python3 "$B/timing_writes.py" "$DSN" "$LABEL"
echo "writes_rc=$? load=$(cut -d' ' -f1-3 /proc/loadavg)"
"$B/run/quiet" python3 "$B/timing_copy.py" "$DSN" "$LABEL"
echo "copy_rc=$? load=$(cut -d' ' -f1-3 /proc/loadavg)"
kill "$(cat "$PIDF")" 2>/dev/null || true
echo "SERVER_KILLED $LABEL"
