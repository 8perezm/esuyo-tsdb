#!/bin/bash
# Wire/client checks: start one esuyo server, run psycopg3+asyncpg, pgjdbc, psql.
set -u
W=$HOME/bench/wt-review-tz6
BIN=$W/target/debug/esuyo-server
DATA=$W/data-wire-$$
PORT=19357
export PYTHONPATH=$HOME/bench/pyclient:$HOME/bench/tools/pylib
mkdir -p "$W/copyfiles-wire"
ESUYO_PASSWORD=change-me "$BIN" --data-dir "$DATA" --listen 127.0.0.1:$PORT \
  --copy-dir $W/copyfiles-wire >$W/wire_server.log 2>&1 &
PID=$!
echo WIRE_PID=$PID
for i in $(seq 1 100); do
  python3 -c "import psycopg;psycopg.connect(host='127.0.0.1',port=$PORT,user='esuyo',password='change-me',dbname='esuyo',connect_timeout=1).close()" 2>/dev/null && break
  sleep 0.2
done
cd $W
export WIRE_EXTERNAL=1 ES_BASE=$W ESUYO_BIN=$BIN
echo "=== psycopg3 + asyncpg ==="
timeout 300 python3 wire.py 2>&1 | tee wire_py.log
echo "=== pgjdbc ==="
timeout 120 java -cp "$HOME/bench/tools/postgresql-42.7.4.jar:$W" Wire 2>&1 | tee wire_jdbc.log
echo "=== psql ==="
PSQL=$HOME/bench/tools/psql-inst/usr/lib/postgresql/16/bin/psql
PGPASSWORD=change-me timeout 120 "$PSQL" -h 127.0.0.1 -p $PORT -U esuyo -d esuyo -X -c \
  "SET TIME ZONE 'America/New_York'; SELECT pg_typeof(TIMESTAMPTZ '2024-06-15 12:00:00+00'), TIMESTAMPTZ '2024-06-15 12:00:00+00', pg_typeof(to_timestamp(0)), to_timestamp(0), DATE '2024-06-15', interval '1 day 02:03:04';" 2>&1 | tee wire_psql.log
kill $PID 2>/dev/null; wait $PID 2>/dev/null
echo WIRE_DONE
