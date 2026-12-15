#!/usr/bin/env bash
# Start private PG18 oracle on the laptop. Usage: bash pg18_start.sh [port]
set -u
PORT=${1:-19750}
BASE=$HOME/bench/pg18
export LD_LIBRARY_PATH=$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu:$BASE/usr/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
BIN=$BASE/usr/usr/lib/postgresql/18/bin
W=$HOME/bench/wt-review-tz5-srv
PGDATA=$W/pgdata
PGSOCK=$W/pgsock
mkdir -p "$PGDATA" "$PGSOCK"
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  "$BIN/initdb" -D "$PGDATA" --encoding=UTF8 --no-locale --auth=trust --no-instructions >"$W/pg_init.log" 2>&1 || { cat "$W/pg_init.log"; exit 1; }
  cat >> "$PGDATA/postgresql.conf" <<EOF

listen_addresses = '127.0.0.1'
port = $PORT
unix_socket_directories = '$PGSOCK'
shared_buffers = 64MB
max_connections = 80
jit = off
fsync = off
synchronous_commit = off
full_page_writes = off
log_min_messages = warning
EOF
fi
"$BIN/pg_ctl" -D "$PGDATA" -l "$W/pg.log" -o "-p $PORT" start -w || { tail -50 "$W/pg.log"; exit 1; }
echo "--- version / tzdata ---"
export PYTHONPATH=$HOME/bench/pyclient
python3 -c "import psycopg; c=psycopg.connect(host='127.0.0.1',port=$PORT,user='postgres',dbname='postgres'); print(c.execute('select version()').fetchone()[0]); print('tz names',c.execute('select count(*) from pg_timezone_names').fetchone()[0]); print('server_version_num',c.execute('show server_version_num').fetchone()[0])" 2>&1 | head -10
echo PG_STARTED
