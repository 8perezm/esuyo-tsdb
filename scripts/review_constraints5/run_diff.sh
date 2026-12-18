#!/usr/bin/env bash
# PG18.7 oracle vs esuyo branch differential on the server. Ports 22960/22961.
set -u
W=$HOME/bench/wt-review-constraints4-srv
SRC=$W/src
BIN=$W/target/debug/esuyo-server
BASE=$HOME/bench/tools/pgserver
export LD_LIBRARY_PATH=$BASE/usr/lib/x86_64-linux-gnu:$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
PGBIN=$BASE/usr/lib/postgresql/18/bin
PGDATA=$W/pgdata2; PGSOCK=$W/pgsock2; PLOG=$W/pg2.log
ESDD=$W/esdata; ESLOG=$W/es.log
PGPORT=22960; ESPORT=22961
mkdir -p "$PGDATA" "$PGSOCK" "$ESDD" "$W/diff"
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  "$PGBIN/initdb" -D "$PGDATA" --encoding=UTF8 --locale=C --auth=trust -U postgres --no-instructions >"$W/pg_init2.log" 2>&1 || { cat "$W/pg_init2.log"; exit 1; }
  cat >> "$PGDATA/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $PGPORT
unix_socket_directories = '$PGSOCK'
shared_buffers = 64MB
max_connections = 120
jit = off
fsync = off
synchronous_commit = off
full_page_writes = off
log_min_messages = warning
EOF
fi
"$PGBIN/pg_ctl" -D "$PGDATA" -l "$PLOG" -o "-p $PGPORT" start -w || { tail -30 "$PLOG"; exit 1; }
nohup "$BIN" --data-dir "$ESDD" --listen "127.0.0.1:$ESPORT" --auth trust --user esuyo --max-connections 300 > "$ESLOG" 2>&1 &
ESPID=$!
echo "ES_PID=$ESPID" > "$W/diff/pids.txt"
for i in $(seq 1 100); do
  PYTHONPATH=$HOME/bench/pyclient python3 -c "import psycopg; psycopg.connect('host=127.0.0.1 port=$ESPORT dbname=esuyo user=esuyo connect_timeout=1').close()" 2>/dev/null && break
  sleep 0.2
done
export PYTHONPATH=$HOME/bench/pyclient PG_PORT=$PGPORT ES_PORT=$ESPORT
cd "$SRC/scripts/review_constraints2"
echo "=== PG VERSION ==="
python3 -c "import psycopg; c=psycopg.connect('host=127.0.0.1 port=$PGPORT dbname=postgres user=postgres'); print(c.execute('select version()').fetchone()[0])"
echo "=== GEN_DIFF $(date -u +%FT%TZ) ==="
timeout 1500 python3 gen_diff.py "$W/diff/gendiff.out" 2>"$W/diff/gendiff.err"
echo "GENDIFF_EXIT=$?"
echo "=== SEEDED_DIFF $(date -u +%FT%TZ) ==="
cd "$SRC/scripts/review_constraints"
timeout 1200 python3 seeded_diff.py "$W/diff/seeded.out" 2>"$W/diff/seeded.err"
echo "SEEDED_EXIT=$?"
"$PGBIN/pg_ctl" -D "$PGDATA" stop -m fast >/dev/null 2>&1
kill "$ESPID" 2>/dev/null; wait "$ESPID" 2>/dev/null
echo "DIFF_DONE $(date -u +%FT%TZ)"
