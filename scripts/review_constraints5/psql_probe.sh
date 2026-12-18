#!/usr/bin/env bash
# psql \d and \d+ reflection probe on the branch. Port 22962.
set -u
W=$HOME/bench/wt-review-constraints4-srv
BIN=$W/target/debug/esuyo-server
DD=$W/pdata; LOG=$W/psql_srv.log; PG=22962
mkdir -p "$DD" "$W/client"
export LD_LIBRARY_PATH=$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu
PSQL=$HOME/bench/tools/pgclient/usr/lib/postgresql/18/bin/psql
nohup "$BIN" --data-dir "$DD" --listen "127.0.0.1:$PG" --auth trust --user esuyo --max-connections 200 > "$LOG" 2>&1 &
PID=$!
for i in $(seq 1 100); do "$PSQL" -X -q -h 127.0.0.1 -p $PG -U esuyo -d esuyo -c "SELECT 1" >/dev/null 2>&1 && break; sleep 0.2; done
{
  echo "=== version ==="
  "$PSQL" -X -q -h 127.0.0.1 -p $PG -U esuyo -d esuyo -c "SELECT version()"
  echo "=== create ==="
  "$PSQL" -X -q -h 127.0.0.1 -p $PG -U esuyo -d esuyo -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE cat4 (ts TIMESTAMP, id LONG, code LONG NOT NULL,
  val LONG, d TIMESTAMP DEFAULT now(), g LONG GENERATED ALWAYS AS (val * 2) STORED,
  PRIMARY KEY (id), CHECK (val > 0));
CREATE UNIQUE INDEX cat4_code_key ON cat4 (code);
SQL
  echo "=== \d cat4 ==="
  "$PSQL" -X -h 127.0.0.1 -p $PG -U esuyo -d esuyo -c '\d cat4' 2>&1
  echo "=== \d+ cat4 ==="
  "$PSQL" -X -h 127.0.0.1 -p $PG -U esuyo -d esuyo -c '\d+ cat4' 2>&1
  echo "=== information_schema ==="
  "$PSQL" -X -h 127.0.0.1 -p $PG -U esuyo -d esuyo -c "SELECT constraint_name, constraint_type FROM information_schema.table_constraints WHERE table_name='cat4' ORDER BY 1" 2>&1
  echo "=== pg_constraint ==="
  "$PSQL" -X -h 127.0.0.1 -p $PG -U esuyo -d esuyo -c "SELECT conname,contype,conkey FROM pg_constraint WHERE conrelid='cat4'::regclass ORDER BY 1" 2>&1
} > "$W/client/psql_probe.out" 2>&1
kill "$PID" 2>/dev/null; wait "$PID" 2>/dev/null
echo "PSQL_PROBE_DONE"
