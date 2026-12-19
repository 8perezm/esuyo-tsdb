#!/bin/bash
# Set up my own PostgreSQL 18.7 (C locale) instance under my bench workdir.
set -e
export HOME=/home/miguel
export PGBIN="$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin"
export LD_LIBRARY_PATH="$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
D="$HOME/bench/wt-review-fuzz-sql6-srv"
PORT=20949
mkdir -p "$D/pgsock"
if [ ! -f "$D/pgdata/PG_VERSION" ]; then
  "$PGBIN/initdb" -D "$D/pgdata" -U miguel --encoding=UTF8 --no-locale --auth=trust --no-instructions
fi
"$PGBIN/pg_ctl" -D "$D/pgdata" -l "$D/pg.log" \
  -o "-p $PORT -h 127.0.0.1 -k $D/pgsock -c shared_buffers=64MB -c jit=off -c fsync=off -c synchronous_commit=off -c timezone=UTC" \
  -w start
"$PGBIN/psql" -h 127.0.0.1 -p "$PORT" -U miguel -d postgres -c 'SELECT version();' \
  -c 'SELECT datname,datcollate,datctype FROM pg_database ORDER BY datname;'
echo PG_SETUP_OK
