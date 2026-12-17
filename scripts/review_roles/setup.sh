#!/usr/bin/env bash
# Review-roles lab setup (run on miguel@192.168.5.40, under ~/bench only).
# Starts a private PostgreSQL 18 oracle (port 19800, trust) and the
# esuyo-server under test (port 19810, scram). Loopback only.
set -u
source ~/bench/wt-review-pgoracle/pg_env.sh
W="$HOME/bench/wt-review-roles"
mkdir -p "$W/pgdata" "$W/pgsock" "$W/logs" "$W/data"
printf 'bootpw\n' > "$W/bootpw"

# --- PG oracle: wipe + init cleanly, all settings via command line ---
"$PGBIN/pg_ctl" -D "$W/pgdata" -m immediate -w stop >/dev/null 2>&1 || true
rm -rf "$W/pgdata"
"$PGBIN/initdb" -D "$W/pgdata" --encoding=UTF8 --no-locale --auth=trust --no-instructions \
    >"$W/logs/pg_init.log" 2>&1
PGOPTS="-p 19800 -c listen_addresses=127.0.0.1 -c unix_socket_directories=$W/pgsock"
PGOPTS="$PGOPTS -c shared_buffers=32MB -c max_connections=80 -c jit=off"
PGOPTS="$PGOPTS -c fsync=off -c synchronous_commit=off -c full_page_writes=off"
"$PGBIN/pg_ctl" -D "$W/pgdata" -l "$W/logs/pg.log" -o "$PGOPTS" -w start

# --- esuyo scram on 19810 (fresh data dir for a clean catalog) ---
pkill -f 'esuyo-server --data-dir .*/wt-review-roles/data' >/dev/null 2>&1 || true
sleep 0.3
rm -rf "$W/data/boot"
ESUYO_PASSWORD=bootpw nohup "$W/esuyo-server" \
    --data-dir "$W/data/boot" --listen 127.0.0.1:19810 --auth scram \
    --max-connections 80 --log-queries \
    >"$W/logs/esuyo_boot.log" 2>&1 &
echo $! > "$W/logs/esuyo_boot.pid"
sleep 1

echo "PG: $("$PGBIN/psql" -h 127.0.0.1 -p 19800 -U postgres -d postgres -Atc 'select version();' 2>&1 | head -1)"
echo "ESUYO pid: $(cat "$W/logs/esuyo_boot.pid")"
pgrep -af 'esuyo-server --data-dir .*/wt-review-roles/data' | head -3
echo SETUP_DONE
