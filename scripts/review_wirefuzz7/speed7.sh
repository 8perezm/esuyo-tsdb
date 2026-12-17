#!/bin/bash
# Speed: 3 alternations, each main/new/new/main (or reversed), fresh :memory:
# server per binary, 100k INSERT and 5M COPY, all timed under ~/bench/run/quiet.
# Run on the laptop only.  Usage: bash speed7.sh
cd /home/agent/bench/wt-review-wirefuzz7/src || exit 9
export PATH="$HOME/.cargo/bin:$PATH"
export PYTHONPATH=$HOME/bench/pyclient
B=scripts/review_wirefuzz6/bench6.py
NEW=/home/agent/bench/wf7-esuyo-server
MAIN=/home/agent/bench/wt-review-perf8/esuyo-server-main-rel
PORT=20549
LOG=/home/agent/bench/wf7-speed.log
echo "=== SPEED7 start $(date -u) ===" > "$LOG"
waitp() {
  for i in $(seq 1 120); do
    python3 -c "import socket;s=socket.create_connection(('127.0.0.1',${PORT}),0.3);s.close()" 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}
start() {
  timeout 400 "$1" --data-dir :memory: --listen 127.0.0.1:${PORT} \
      --auth trust --repl-listen off --max-connections 50 \
      > /home/agent/bench/wf7-speed-srv.log 2>&1 &
  SPID=$!
  waitp || echo "SERVER_UP_FAIL $1" >> "$LOG"
}
stop() {
  kill "$SPID" 2>/dev/null
  wait "$SPID" 2>/dev/null
  sleep 0.3
}
for A in 1 2 3; do
  if [ $((A % 2)) -eq 1 ]; then ORDER="main new new main"; else ORDER="new main main new"; fi
  for TAG in $ORDER; do
    if [ "$TAG" = new ]; then BIN=$NEW; else BIN=$MAIN; fi
    start "$BIN"
    python3 "$B" setup "$PORT" insert100k >/dev/null 2>&1
    python3 "$B" setup "$PORT" copy5m >/dev/null 2>&1
    LI=$(~/bench/run/quiet python3 "$B" time "$PORT" insert100k | grep TIME)
    LC=$(~/bench/run/quiet python3 "$B" time "$PORT" copy5m | grep TIME)
    echo "alt=$A bin=$TAG $LI | $LC" >> "$LOG"
    stop
  done
done
echo "SPEED7_DONE $(date -u)" >> "$LOG"
