#!/bin/bash
# Private PostgreSQL 18.7 oracle for review-tz10 (dev-02, user space).
set -u
PORT=${1:-23950}
BASE=$HOME/bench/tools/pgserver
export LD_LIBRARY_PATH=$BASE/usr/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}
BIN=$BASE/usr/lib/postgresql/18/bin
W=$HOME/bench/wt-review-tz10-srv
PGDATA=$W/pgdata_tz10rev
PGSOCK=$W/pgsock_tz10rev
mkdir -p "$PGDATA" "$PGSOCK"
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  "$BIN/initdb" -D "$PGDATA" --encoding=UTF8 --locale=C --auth=trust --no-instructions >"$W/log/pg_init.log" 2>&1 || { cat "$W/log/pg_init.log"; exit 1; }
  cat >> "$PGDATA/postgresql.conf" <<CONF

listen_addresses = '127.0.0.1'
port = $PORT
unix_socket_directories = '$PGSOCK'
shared_buffers = 64MB
max_connections = 120
jit = off
fsync = off
synchronous_commit = off
full_page_writes = off
log_min_messages = warning
CONF
fi
"$BIN/pg_ctl" -D "$PGDATA" -l "$W/log/pg_server.log" -o "-p $PORT" start -w || { tail -50 "$W/log/pg_server.log"; exit 1; }
"$BIN/psql" -h 127.0.0.1 -p $PORT -U miguel -d postgres -Atc "SELECT version(), current_setting('server_version_num')"
echo PG_STARTED_$PORT
