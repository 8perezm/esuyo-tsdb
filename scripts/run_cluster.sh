#!/bin/bash
# One leader + two followers (manual replication) + the same mixed soak.
set -uo pipefail
export PYTHONPATH="$HOME/bench/pyclient"
BASE="$HOME/bench/wt-soak/run/cluster"
MIN="${1:-95}"
OUT="${2:-$BASE/soak.csv}"
mkdir -p "$BASE"
printf '%s\n' 'soak-cluster-secret-9f3c2a1e7b6d8054' > "$BASE/secret"
BIN="$HOME/bench/wt-soak/target/release/esuyo-server"
: > "$BASE/pids.txt"

start_node() {
  local dir="$1" pg="$2" repl="$3" role="$4" nid="$5" follow="$6" metrics="$7"
  mkdir -p "$dir"
  "$BIN" --data-dir "$dir" --listen "127.0.0.1:$pg" --auth trust --user esuyo \
    --max-connections 200 --role "$role" --repl-listen "127.0.0.1:$repl" \
    --cluster-secret-file "$BASE/secret" --node-id "$nid" \
    ${follow:+--follow "127.0.0.1:$follow"} \
    --metrics-listen "127.0.0.1:$metrics" >>"$BASE/$nid.log" 2>&1 &
  echo $! >> "$BASE/pids.txt"
}

start_node "$BASE/db-leader" 15450 15451 leader   leader1 ""      15460
sleep 1
start_node "$BASE/db-f1"     15452 15453 replica  f1      15451   15461
start_node "$BASE/db-f2"     15454 15455 replica  f2      15451   15462

# Wait for leader readiness.
for i in $(seq 1 50); do
  if python3 -c 'import socket;s=socket.create_connection(("127.0.0.1",15450),1);s.close()' 2>/dev/null; then break; fi
  sleep 0.2
done
echo "leader+followers started pids=$(cat "$BASE/pids.txt" | tr '\n' ' ')"

python3 "$HOME/bench/wt-soak/run/soak_load.py" \
  --port 15450 --pidfile "$BASE/pids.txt" --datadir "$BASE/db-leader" \
  --minutes "$MIN" --workers 8 --out "$OUT" >"$BASE/harness.log" 2>&1
RC=$?
echo "harness rc=$RC"
while read -r pid; do kill "$pid" 2>/dev/null; done < "$BASE/pids.txt"
sleep 2
echo "nodes stopped"
tail -30 "$BASE/harness.log"
