#!/bin/bash
# Start a private user-space PostgreSQL 18.7 oracle for review-tz6 (no sudo).
set -u
PORT=19350
BASE=$HOME/bench/pg18
export LD_LIBRARY_PATH=$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu:$BASE/usr/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
BIN=$BASE/usr/usr/lib/postgresql/18/bin
W=$HOME/bench/wt-review-tz6
PGDATA=$W/pgdata
PGSOCK=$W/pgsock
mkdir -p "$PGDATA" "$PGSOCK"
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  "$BIN/initdb" -D "$PGDATA" --encoding=UTF8 --no-locale --auth=trust --no-instructions >"$W/pg_init.log" 2>&1 || { cat "$W/pg_init.log"; exit 1; }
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
"$BIN/pg_ctl" -D "$PGDATA" -l "$W/pg.log" -o "-p $PORT" start -w || { tail -50 "$W/pg.log"; exit 1; }
echo PG_STARTED
