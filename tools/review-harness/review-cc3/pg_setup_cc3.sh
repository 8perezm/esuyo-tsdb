#!/bin/bash
# Private PostgreSQL 18.7 oracle for review-cc3 on dev-03 (port 23800).
set -e
ROOT="$HOME/bench/wt-review-cc3"
PGBIN="$ROOT/pgtools/usr/lib/postgresql/18/bin"
export LD_LIBRARY_PATH="$ROOT/pgtools/usr/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}"
case "$1" in
  start)
    if [ ! -f "$ROOT/pgdata/PG_VERSION" ]; then
      "$PGBIN/initdb" -D "$ROOT/pgdata" --locale=C -A trust -U agent > "$ROOT/pg-init.log" 2>&1
    fi
    "$PGBIN/pg_ctl" -D "$ROOT/pgdata" -l "$ROOT/pg.log" \
      -o "-p 23800 -h 127.0.0.1 -k /tmp" -w start
    "$PGBIN/psql" -h 127.0.0.1 -p 23800 -U agent -d postgres -c "select version()"
    ;;
  stop)
    "$PGBIN/pg_ctl" -D "$ROOT/pgdata" -m fast -w stop
    ;;
  *) echo "usage: $0 start|stop"; exit 2;;
esac
