#!/bin/bash
# 3 alternations current main binary vs this branch binary, on loopback 20549.
set -u
MAIN=${MAIN_BIN:-$HOME/bench/wt-review-perf8/esuyo-server-main-rel}
NEW=${NEW_BIN:-$HOME/bench/wf6-esuyo-server}
SRC=$HOME/bench/wt-review-wirefuzz6/src
P=20549
for round in 1 2 3; do
  for which in main new new main; do
    if [ "$which" = new ]; then B=$NEW; else B=$MAIN; fi
    setsid timeout 300 "$B" --data-dir :memory: --listen 127.0.0.1:$P \
      --auth trust --repl-listen off --max-connections 20 >/dev/null 2>&1 &
    SPID=$!
    for i in $(seq 1 100); do (echo > /dev/tcp/127.0.0.1/$P) 2>/dev/null && break; sleep 0.1; done
    PYTHONPATH=$HOME/bench/pyclient python3 "$SRC/scripts/review_wirefuzz6/bench6.py" setup $P insert100k >/dev/null 2>&1
    for w in insert100k copy5m; do
      printf "SPEED r=%s %s %s " "$round" "$which" "$w"
      "$HOME/bench/run/quiet" env PYTHONPATH=$HOME/bench/pyclient timeout 300 \
        python3 "$SRC/scripts/review_wirefuzz6/bench6.py" time $P $w 2>&1 | tail -1
    done
    kill -TERM -$SPID 2>/dev/null || kill $SPID 2>/dev/null
    sleep 1
  done
done
echo SPEED_DONE
