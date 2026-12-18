#!/bin/bash
# Start fixed esuyo server and PostgreSQL 18.7 oracle, all loopback, bounded lifetime.
set -u
B=$HOME/bench
PGBIN=$B/tools/pgserver/usr/lib/postgresql/18/bin
export LD_LIBRARY_PATH="$B/tools/pgserver/usr/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}"

mkdir -p "$B/lb-fixed-data" "$B/lb-pgdata" "$B/lb-logs"
printf 'client-check-secret\n' > "$B/lb-secret.txt"

# esuyo fixed (trust) on 21300, default memory budgets
if ! pgrep -f 'lb-fixed-server.*21300' >/dev/null; then
  nohup timeout 5400 "$B/lb-fixed-server" --data-dir "$B/lb-fixed-data" \
    --listen 127.0.0.1:21300 --auth trust --role leader \
    --cluster-secret-file "$B/lb-secret.txt" --node-id review-fixed \
    > "$B/lb-logs/fixed.log" 2>&1 < /dev/null &
  echo "fixed pid=$!"
fi

# PostgreSQL 18.7 oracle on 21310, locale C, trust
if [ ! -f "$B/lb-pgdata/PG_VERSION" ]; then
  "$PGBIN/initdb" -D "$B/lb-pgdata" --locale=C -A trust -U esuyo \
    > "$B/lb-logs/pg-init.log" 2>&1 || { echo INITDB_FAILED; tail -20 "$B/lb-logs/pg-init.log"; }
fi
if ! pgrep -f 'lb-pgdata' >/dev/null; then
  nohup timeout 5400 "$PGBIN/postgres" -D "$B/lb-pgdata" -h 127.0.0.1 -p 21310 \
    -k "$B/lb-logs" > "$B/lb-logs/pg.log" 2>&1 < /dev/null &
  echo "pg pid=$!"
fi
sleep 3
echo ---FIXED---
tail -5 "$B/lb-logs/fixed.log"
echo ---PG---
tail -5 "$B/lb-logs/pg.log"
