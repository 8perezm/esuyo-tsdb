#!/usr/bin/env bash
# Start a private PG18 oracle for review-tz4. Port 19600, loopback only.
set -u
W="$HOME/bench/wt-review-tz4"
source "$HOME/bench/wt-review-pgoracle/pg_env.sh"
export PGDATA="$W/pgdata"
export PGSOCK="$W/pgsock"
mkdir -p "$PGDATA" "$PGSOCK"
# Show installed PG tzdata metadata locations
echo "PG_SHARE_TZ:"
find "$HOME/bench/tools/pgserver/usr/share" -maxdepth 4 -iname 'tzdata*' 2>/dev/null | head -10
SHARE_TZ=$(find "$HOME/bench/tools/pgserver/usr/share" -maxdepth 4 -name tzdata.zi 2>/dev/null | head -1)
[ -n "$SHARE_TZ" ] && echo "PG_TZDATA_VER $(head -1 "$SHARE_TZ")"
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  "$PGBIN/initdb" -D "$PGDATA" --encoding=UTF8 --no-locale --auth=trust --no-instructions >"$W/pg_init.log" 2>&1
  cat >> "$PGDATA/postgresql.conf" <<EOF

listen_addresses = '127.0.0.1'
port = 19600
unix_socket_directories = '$PGSOCK'
shared_buffers = 32MB
max_connections = 60
jit = off
io_method = sync
fsync = off
synchronous_commit = off
full_page_writes = off
EOF
fi
"$PGBIN/pg_ctl" -D "$PGDATA" -l "$W/pg.log" -o "-p 19600" start -w
pgrep -af 'postgres -D .*wt-review-tz4/pgdata' | head -2
"$PGBIN/psql" -h 127.0.0.1 -p 19600 -U postgres -d postgres -Atc "select version(); select count(*) from pg_timezone_names;" 2>&1 | head -5
echo PG_SETUP_DONE
