#!/bin/bash
# Start review-roles8 oracle/target servers on loopback. Idempotent.
set -u
ROOT="$HOME/bench/wt-review-roles7-srv"
BIN="$ROOT/target/release/esuyo-server"
PGROOT="$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin"
PGLIB="$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
export LD_LIBRARY_PATH="$PGLIB${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
mkdir -p "$ROOT/run8"

# --- PostgreSQL 18.7 oracle on 22010 ---
if [ ! -f "$ROOT/run8/pgdata/PG_VERSION" ]; then
  "$PGROOT/initdb" -D "$ROOT/run8/pgdata" -A trust -U miguel --no-instructions >"$ROOT/run8/initdb.log" 2>&1 || { cat "$ROOT/run8/initdb.log"; exit 1; }
  printf "listen_addresses='127.0.0.1'\nport=22010\nunix_socket_directories=''\nfsync=off\nsynchronous_commit=off\n" >> "$ROOT/run8/pgdata/postgresql.conf"
fi
if ! "$PGROOT/pg_ctl" -D "$ROOT/run8/pgdata" status >/dev/null 2>&1; then
  "$PGROOT/pg_ctl" -D "$ROOT/run8/pgdata" -l "$ROOT/run8/pg.log" -w start || { cat "$ROOT/run8/pg.log"; exit 1; }
fi

# --- ES SCRAM target on 22011 (bootstrap esuyo/bootpw) ---
printf 'bootpw\n' > "$ROOT/run8/es_pw"
if ! pgrep -f "esuyo-server --data-dir $ROOT/run8/es_scram" >/dev/null 2>&1; then
  nohup timeout 5400 "$BIN" --data-dir "$ROOT/run8/es_scram" --listen 127.0.0.1:22011 \
     --auth scram --user esuyo --password-file "$ROOT/run8/es_pw" \
     --repl-listen off >"$ROOT/run8/es_scram.log" 2>&1 &
  echo "es_scram pid=$!"
fi
# --- ES trust target on 22012 ---
if ! pgrep -f "esuyo-server --data-dir $ROOT/run8/es_trust" >/dev/null 2>&1; then
  nohup timeout 5400 "$BIN" --data-dir "$ROOT/run8/es_trust" --listen 127.0.0.1:22012 \
     --auth trust --user esuyo --repl-listen off >"$ROOT/run8/es_trust.log" 2>&1 &
  echo "es_trust pid=$!"
fi
sleep 2
echo READY
"$PGROOT/pg_isready" -h 127.0.0.1 -p 22010 || true
