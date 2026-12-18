#!/usr/bin/env bash
# Race + crash probes on the branch. Uses ports 22964/22965 (in range).
set -u
W=$HOME/bench/wt-review-constraints4-srv
SRC=$W/src
mkdir -p "$W/rc"
export PYTHONPATH=$HOME/bench/pyclient
ESPORT=22964
P=$W/target/debug/esuyo-server
DD=$W/rcdata
rm -rf "$DD" 2>/dev/null || true
mkdir -p "$DD"
nohup "$P" --data-dir "$DD" --listen 127.0.0.1:$ESPORT --auth trust --user esuyo --max-connections 300 > "$W/rc/es.log" 2>&1 &
EPID=$!
for i in $(seq 1 100); do
  PYTHONPATH=$HOME/bench/pyclient python3 -c "import psycopg; psycopg.connect('host=127.0.0.1 port=$ESPORT dbname=esuyo user=esuyo connect_timeout=1').close()" 2>/dev/null && break; sleep 0.2; done
cd "$SRC/scripts/review_constraints"
echo "=== RACE CHECK $(date -u +%FT%TZ) ==="
ES_PORT=$ESPORT PG_PORT=22960 timeout 900 python3 race_probe.py check 20000 0,2,10,30,80 > "$W/rc/race_check.out" 2>"$W/rc/race_check.err"
echo "RACE_CHECK_RC=$?"
cat "$W/rc/race_check.out"
echo "=== RACE NN $(date -u +%FT%TZ) ==="
ES_PORT=$ESPORT PG_PORT=22960 timeout 900 python3 race_probe.py nn 20000 0,2,10,30,80 > "$W/rc/race_nn.out" 2>"$W/rc/race_nn.err"
echo "RACE_NN_RC=$?"
cat "$W/rc/race_nn.out"
kill "$EPID" 2>/dev/null; wait "$EPID" 2>/dev/null

echo "=== CRASH PROBE $(date -u +%FT%TZ) ==="
sed -e "s#~/bench/wt-review-constraints-srv/target/debug/esuyo-server#$W/target/debug/esuyo-server#" \
    -e "s#~/bench/wt-review-constraints-srv/work/crash_probe#$W/rc/crash_probe#" \
    -e "s/PORT = 19655/PORT = 22965/" \
    "$SRC/scripts/review_constraints/crash_probe.py" > "$W/rc/crash_probe_local.py"
timeout 900 python3 "$W/rc/crash_probe_local.py" > "$W/rc/crash.out" 2>"$W/rc/crash.err"
echo "CRASH_RC=$?"
cat "$W/rc/crash.out"
echo "=== VERIFY-DATA $(date -u +%FT%TZ) ==="
"$P" admin verify-data "$W/rc/crash_probe/c1" > "$W/rc/verify.txt" 2>&1
echo "VERIFY_RC=$?"
tail -5 "$W/rc/verify.txt"
echo "RCRASH_DONE $(date -u +%FT%TZ)"
