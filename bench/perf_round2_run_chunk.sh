#!/bin/bash
# Usage: perf_round2_run_chunk.sh <bin> <data-dir> <port> <label> <only> <out.jsonl>
# Starts one server over <data-dir>, runs perf_hunt.py reads, kills server.
set -u
BIN="$1"; DATA="$2"; PORT="$3"; LABEL="$4"; ONLY="$5"; OUT="$6"
export PYTHONPATH="$HOME/bench/pyclient"
cd "$HOME/bench/wt-perf-hunt2/src" || exit 1
"$BIN" --data-dir "$DATA" --auth trust --listen "127.0.0.1:$PORT" >"$HOME/bench/wt-perf-hunt2/srv-$LABEL-$PORT.log" 2>&1 &
SRVPID=$!
trap 'kill $SRVPID 2>/dev/null; wait $SRVPID 2>/dev/null' EXIT
for i in $(seq 1 60); do
  (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && { exec 3>&- 3<&-; break; }
  sleep 1
done
python3 scripts/perf_hunt.py --port "$PORT" --repeat 3 --only "$ONLY" --out "$OUT" --label "$LABEL"
