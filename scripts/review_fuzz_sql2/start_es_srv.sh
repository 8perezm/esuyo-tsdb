#!/bin/bash
BIN="$HOME/bench/wt-review-fuzz-sql2-srv/src/target/release/esuyo-server"
nohup timeout 3600 "$BIN" --data-dir :memory: --listen 127.0.0.1:19452 --auth trust --user esuyo \
  > "$HOME/bench/wt-review-fuzz-sql2-srv/es-probe.log" 2>&1 &
echo $! > "$HOME/bench/wt-review-fuzz-sql2-srv/es-probe.pid"
sleep 3
ps -p "$(cat "$HOME/bench/wt-review-fuzz-sql2-srv/es-probe.pid")" -o pid,cmd --no-headers 2>&1
