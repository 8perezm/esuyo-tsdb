#!/usr/bin/env bash
# Seeded differential + negative control (pristine main) on the server. Ports 22960/22961.
set -u
W=$HOME/bench/wt-review-constraints4-srv
SRC=$W/src
BASE=$HOME/bench/tools/pgserver
export LD_LIBRARY_PATH=$BASE/usr/lib/x86_64-linux-gnu:$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
PGBIN=$BASE/usr/lib/postgresql/18/bin
PGDATA=$W/pgdata2; PGSOCK=$W/pgsock2
PGPORT=22960; ESPORT=22961
mkdir -p "$W/diff"
"$PGBIN/pg_ctl" -D "$PGDATA" -l "$W/pg2.log" -o "-p $PGPORT" start -w || { tail -20 "$W/pg2.log"; exit 1; }
export PYTHONPATH=$HOME/bench/pyclient PG_PORT=$PGPORT ES_PORT=$ESPORT

start_es() {  # $1 binary $2 datadir $3 log -> writes pid to $4
  nohup "$1" --data-dir "$2" --listen "127.0.0.1:$ESPORT" --auth trust --user esuyo --max-connections 300 > "$3" 2>&1 &
  echo $!
}
wait_es() { for i in $(seq 1 100); do
  PYTHONPATH=$HOME/bench/pyclient python3 -c "import psycopg; psycopg.connect('host=127.0.0.1 port=$ESPORT dbname=esuyo user=esuyo connect_timeout=1').close()" 2>/dev/null && return 0; sleep 0.2; done; return 1; }

echo "=== SEEDED DIFF $(date -u +%FT%TZ) ==="
P=$(start_es "$W/target/debug/esuyo-server" "$W/sdata" "$W/seed_es.log"); wait_es
cd "$SRC/scripts/review_constraints"
timeout 900 python3 seeded_diff.py 1 20 > "$W/diff/seeded2.out" 2>"$W/diff/seeded2.err"
echo "SEEDED_RC=$?"
tail -1 "$W/diff/seeded2.out"
kill "$P" 2>/dev/null; wait "$P" 2>/dev/null

echo "=== NEGATIVE CONTROL: main binary $(date -u +%FT%TZ) ==="
P=$(start_es "$W/main-release-esuyo" "$W/mdata" "$W/main_es.log"); wait_es
cd "$SRC/scripts/review_constraints2"
timeout 1500 python3 gen_diff.py "$W/diff/gendiff_main.out" 2>"$W/diff/gendiff_main.err"
echo "GENDIFF_MAIN_RC=$?"
grep -o 'divergences=[0-9]*' "$W/diff/gendiff_main.out" | tail -1
kill "$P" 2>/dev/null; wait "$P" 2>/dev/null
"$PGBIN/pg_ctl" -D "$PGDATA" stop -m fast >/dev/null 2>&1
echo "DIFF2_DONE $(date -u +%FT%TZ)"
