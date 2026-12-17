#!/bin/bash
B=$HOME/bench
export PYTHONPATH="$B/pyclient"
run() {
  echo "=== $1 ==="
  DATA=/dev/shm/lb-sample-$1
  mkdir -p "$DATA"
  nohup timeout 300 "$2" --data-dir "$DATA" --listen "127.0.0.1:$3" \
    --auth trust --role standalone --repl-listen off > "/dev/shm/lb-sample-$1.log" 2>&1 < /dev/null &
  pid=$!
  sleep 3
  "$B/run/quiet" python3 "$B/timing_sampleby.py" "host=127.0.0.1 port=$3 dbname=esuyo user=esuyo" "$1"
  echo "sampleby_rc=$? load=$(cut -d' ' -f1-3 /proc/loadavg)"
  kill "$pid" 2>/dev/null || true
}
run SF "$B/lb-fixed-server-lap" 21330
run SM "$B/lb-main-server-lap" 21331
