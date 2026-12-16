#!/usr/bin/env bash
# One-time, user-space setup of a private PostgreSQL 18 oracle + one esuyo
# server for review-correlated. Run as miguel on 192.168.5.40.
# Ports: PG 19900, esuyo 19910 (loopback only). No sudo, no system changes.
set -euo pipefail
B="$HOME/bench"
W="$B/wt-review-correlated"
PGBIN="$B/tools/pgserver/usr/lib/postgresql/18/bin"
mkdir -p "$W/pgdata" "$W/pgsock" "$W/logs"

if [ ! -f "$W/pgdata/PG_VERSION" ]; then
  "$PGBIN/initdb" -D "$W/pgdata" --encoding=UTF8 --no-locale \
    --auth=trust --no-instructions >"$W/pg_init.log" 2>&1
fi
# Force our settings on every (re)start by appending to the end of the file,
# but only once (idempotent by marker). Strip any previous (possibly mangled)
# copies of the settings first.
sed -i "/^listen_addresses *=/d; /^unix_socket_directories *=/d; /^port *=/d" \
  "$W/pgdata/postgresql.conf"
if ! grep -q 'REVIEW_CORRELATED' "$W/pgdata/postgresql.conf"; then
  cat >> "$W/pgdata/postgresql.conf" <<'EOF'

# REVIEW_CORRELATED
listen_addresses = '127.0.0.1'
port = 19900
unix_socket_directories = '/home/miguel/bench/wt-review-correlated/pgsock'
shared_buffers = 32MB
max_connections = 60
jit = off
io_method = sync
fsync = off
synchronous_commit = off
full_page_writes = off
EOF
fi

export LD_LIBRARY_PATH="$B/tools/pgserver/usr/lib/x86_64-linux-gnu:$B/tools/libpq/usr/lib/x86_64-linux-gnu"
"$PGBIN/pg_ctl" -D "$W/pgdata" -l "$W/logs/pg.log" -o "-p 19900" start -w \
  || { echo '--- pg.log ---'; tail -30 "$W/logs/pg.log"; exit 1; }
"$PGBIN/psql" -h 127.0.0.1 -p 19900 -U miguel -d postgres -Atc 'select version()'

if [ ! -x "$W/esuyo-server" ]; then
  cp "$B/review-int13/esuyo-server" "$W/esuyo-server"
fi
if pgrep -f 'esuyo-server.*127.0.0.1:19910' >/dev/null; then
  echo 'esuyo already running'
else
  nohup "$W/esuyo-server" --data-dir :memory: --listen 127.0.0.1:19910 \
    --auth trust --user esuyo >"$W/logs/esuyo.log" 2>&1 &
  echo $! >"$W/logs/esuyo.pid"
fi
sleep 1
"$PGBIN/pg_isready" -h 127.0.0.1 -p 19900
echo "PG_READY psql -h 127.0.0.1 -p 19900 -U postgres -d postgres"
echo "ESUYO_PID $(cat "$W/logs/esuyo.pid" 2>/dev/null || echo n/a)"
