#!/bin/bash
export HOME=/home/miguel
export LD_LIBRARY_PATH=$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu
PGBIN=$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin
D=$HOME/bench/wt-review-fuzz-sql2-srv
echo "--- before ---"
ps -p "$(cat $D/es-probe.pid 2>/dev/null)" -o pid,cmd --no-headers 2>&1 || true
"$PGBIN/pg_ctl" -D "$D/pgdata" stop -m immediate 2>&1 | head -3
EP=$(cat "$D/es-probe.pid" 2>/dev/null)
if [ -n "$EP" ]; then kill "$EP" 2>/dev/null || true; sleep 1; kill -9 "$EP" 2>/dev/null || true; fi
# kill any child esuyo listening on 19452 started by the timeout wrapper
for pid in $(pgrep -f '127.0.0.1:19452' 2>/dev/null); do
  if ps -p "$pid" -o args= 2>/dev/null | grep -q 'wt-review-fuzz-sql2-srv'; then kill "$pid" 2>/dev/null || true; fi
done
rm -rf "$D/target" "$D/pgdata" "$D/pgsock"
find "$D" -maxdepth 1 -type d -name 'fuzzsql-*' -exec rm -rf {} + 2>/dev/null
rm -f "$D"/*.log
echo "--- after ---"
ps -p "$EP" -o pid,cmd --no-headers 2>&1 || echo "probe server stopped"
du -sh "$D" 2>/dev/null
df -h "$HOME/bench" | tail -1
