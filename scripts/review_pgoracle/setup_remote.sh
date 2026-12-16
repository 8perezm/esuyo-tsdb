#!/usr/bin/env bash
# One-time, user-space setup of the PostgreSQL oracle + one esuyo server.
# Run as miguel on dev-02 (miguel@192.168.5.40). No sudo, no system changes.
# Safe to re-run: existing data dirs are left alone.
set -euo pipefail
B="$HOME/bench"
W="$B/wt-review-pgoracle"
PGBIN="$B/tools/pgserver/usr/lib/postgresql/18/bin"
PGLIBS="$B/tools/pgserver/usr/lib/x86_64-linux-gnu"

mkdir -p "$B/pgoracle-dl" "$B/tools/pgserver" "$W/pgdata" "$W/pgsock"

if [ ! -x "$PGBIN/initdb" ]; then
  ( cd "$B/pgoracle-dl"
    apt-get download postgresql-18 postgresql-client-18 libpq5 liburing2
    for d in postgresql-18 libpq5 postgresql-client-18 liburing2; do
      dpkg -x ${d}_*.deb "$B/tools/pgserver"
    done )
fi

cat > "$W/pg_env.sh" <<EOF
export PGBIN="$PGBIN"
export PGLIBS="$PGLIBS"
export LD_LIBRARY_PATH="$PGLIBS:$B/tools/libpq/usr/lib/x86_64-linux-gnu"
export PATH="$PGBIN:\$PATH"
export PGDATA="$W/pgdata"
export PGSOCK="$W/pgsock"
EOF
# shellcheck disable=SC1090
source "$W/pg_env.sh"

if [ ! -f "$PGDATA/PG_VERSION" ]; then
  "$PGBIN/initdb" -D "$PGDATA" --encoding=UTF8 --no-locale --auth=trust --no-instructions
  cat >> "$PGDATA/postgresql.conf" <<EOF

listen_addresses = '127.0.0.1'
port = 19700
unix_socket_directories = '$W/pgsock'
shared_buffers = 32MB
max_connections = 40
jit = off
io_method = sync
fsync = off
synchronous_commit = off
full_page_writes = off
EOF
fi

"$PGBIN/pg_ctl" -D "$PGDATA" -l "$W/pg.log" start -w || true

if [ ! -x "$W/esuyo-server" ]; then
  cp "$B/review-int10/esuyo-server" "$W/esuyo-server"
fi
if ! pgrep -f 'esuyo-server.*127.0.0.1:19710' >/dev/null; then
  nohup "$W/esuyo-server" --data-dir :memory: --listen 127.0.0.1:19710 \
    --auth trust --user esuyo > "$W/esuyo19710.log" 2>&1 &
  echo $! > "$W/esuyo19710.pid"
fi

"$PGBIN/pg_isready" -h 127.0.0.1 -p 19700
echo "setup complete; esuyo pid: $(cat "$W/esuyo19710.pid" 2>/dev/null || echo n/a)"
