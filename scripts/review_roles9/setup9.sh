#!/bin/bash
# Review-roles9: start PG 18.7 oracle (22100) and ES SCRAM target (22101).
# All ES servers are started under `timeout`; stop only our own ports.
set -u
ROOT="$HOME/bench/wt-review-roles8-srv"
BIN="$ROOT/target/release/esuyo-server"
PGROOT="$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin"
PGLIB="$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
export LD_LIBRARY_PATH="$PGLIB${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
mkdir -p "$ROOT/run9"
printf 'bootpw\n' > "$ROOT/run9/es_pw"
printf 'a-secret-for-review-roles9-0123456789abcdef\n' > "$ROOT/run9/cluster_secret"

if [ ! -f "$ROOT/run9/pgdata/PG_VERSION" ]; then
  "$PGROOT/initdb" -D "$ROOT/run9/pgdata" -A trust -U miguel --no-instructions >"$ROOT/run9/initdb.log" 2>&1 || { cat "$ROOT/run9/initdb.log"; exit 1; }
  printf "listen_addresses='127.0.0.1'\nport=22100\nunix_socket_directories=''\nfsync=off\nsynchronous_commit=off\n" >> "$ROOT/run9/pgdata/postgresql.conf"
fi
if ! "$PGROOT/pg_ctl" -D "$ROOT/run9/pgdata" status >/dev/null 2>&1; then
  "$PGROOT/pg_ctl" -D "$ROOT/run9/pgdata" -l "$ROOT/run9/pg.log" -w start || { cat "$ROOT/run9/pg.log"; exit 1; }
fi

if ! pgrep -f "esuyo-server --data-dir $ROOT/run9/es_main" >/dev/null 2>&1; then
  nohup timeout 3600 "$BIN" --data-dir "$ROOT/run9/es_main" --listen 127.0.0.1:22101 \
    --auth scram --user esuyo --password-file "$ROOT/run9/es_pw" \
    --repl-listen off >"$ROOT/run9/es_main.log" 2>&1 &
  echo "es_main pid=$!"
fi
sleep 2
"$PGROOT/pg_isready" -h 127.0.0.1 -p 22100 || true
echo READY9
