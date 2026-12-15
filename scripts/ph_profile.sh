#!/bin/bash
# usage: ph_profile.sh <server_pid> <Qnn> <port> [timeout_s]
# Records a perf callgraph of the server while one query runs, then prints
# the top report entries. Run on the bench laptop; loopback only.
set -u
PID="$1"; NAME="$2"; PORT="$3"; LIM="${4:-120}"
BASE="$HOME/bench/wt-perf-hunt"
cd "$BASE/src" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
SQL=$(python3 -c "from scripts.perf_hunt import QUERIES; print([q[1] for q in QUERIES if q[0]=='$NAME'][0])")
[ -z "$SQL" ] && { echo "no such query $NAME"; exit 2; }
echo "profiling $NAME: ${SQL:0:120}" >&2
perf record -F 99 -g -p "$PID" -o "$BASE/perf-$NAME.data" -- sleep "$LIM" >/dev/null 2>&1 &
PP=$!
SQL="$SQL" PORT="$PORT" python3 - <<'PY' >/dev/null 2>&1
import os, psycopg, time, sys
c = psycopg.connect(f"host=127.0.0.1 port={os.environ['PORT']} user=esuyo dbname=postgres", autocommit=True)
t = time.time()
try:
    cur = c.execute(os.environ['SQL'])
    if cur.description:
        n = 0
        while cur.fetchmany(50000):
            n += 1
except Exception as e:
    print("QUERY ERR", e, file=sys.stderr)
print(f"query wall {time.time()-t:.3f}s", file=sys.stderr)
c.close()
PY
RC=$?
kill -INT "$PP" 2>/dev/null || true
wait "$PP" 2>/dev/null || true
echo "=== perf report $NAME (top 40, no children) ==="
perf report --stdio --no-children -i "$BASE/perf-$NAME.data" 2>/dev/null | sed -n '1,60p'
echo "=== query rc=$RC ==="
