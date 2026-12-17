#!/bin/bash
# Round-2 functional probes on the SERVER (PG oracle + esuyo r2/main).
# Usage: bash run_func.sh <stage>   (setup|set|oracle|bound|clients|kill)
set -u
B=$HOME/bench
S=$B/wt-review-limits-batch2/src/scripts/review_limits8
PGBIN=$B/tools/pgserver/usr/lib/postgresql/18/bin
export LD_LIBRARY_PATH="$B/tools/pgserver/usr/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}"
export PYTHONPATH="$B/pyclient"
R2=$B/lb8-fixed-server
MN=$B/lb8-main-server
D2=$B/lb8-r2-data; DM=$B/lb8-main-data; DP=$B/lb8-pgdata
LOGS=$B/lb8-logs; mkdir -p "$LOGS"
D_R2="host=127.0.0.1 port=21700 dbname=esuyo user=esuyo"
D_MN="host=127.0.0.1 port=21701 dbname=esuyo user=esuyo"
D_PG="host=127.0.0.1 port=21710 dbname=postgres user=esuyo"

setup() {
  printf 'client-check-secret\n' > "$B/lb8-secret.txt"
  if [ ! -f "$DP/PG_VERSION" ]; then
    "$PGBIN/initdb" -D "$DP" --locale=C -A trust -U esuyo > "$LOGS/pg-init.log" 2>&1 \
      || { echo INITDB_FAIL; tail -20 "$LOGS/pg-init.log"; }
  fi
  nohup timeout 5400 "$PGBIN/postgres" -D "$DP" -h 127.0.0.1 -p 21710 -k "$LOGS" \
    > "$LOGS/pg.log" 2>&1 < /dev/null & echo "pg_pid=$!"
  nohup timeout 5400 "$R2" --data-dir "$D2" --listen 127.0.0.1:21700 --auth trust \
    --role leader --cluster-secret-file "$B/lb8-secret.txt" --node-id r2 \
    > "$LOGS/r2.log" 2>&1 < /dev/null & echo "r2_pid=$!"
  nohup timeout 5400 "$MN" --data-dir "$DM" --listen 127.0.0.1:21701 --auth trust \
    --role leader --cluster-secret-file "$B/lb8-secret.txt" --node-id mn \
    > "$LOGS/main.log" 2>&1 < /dev/null & echo "main_pid=$!"
  sleep 4
  for p in 21700 21701 21710; do
    python3 -c "import psycopg,sys; psycopg.connect('host=127.0.0.1 port=$p dbname=esuyo user=esuyo connect_timeout=2',autocommit=True).close(); print('port $p OK')" 2>&1 \
      || python3 -c "import psycopg; psycopg.connect('host=127.0.0.1 port=$p dbname=postgres user=esuyo connect_timeout=2',autocommit=True).close(); print('port $p OK(pg)')" 2>&1
  done
}

stage_set() {
  timeout 300 python3 "$S/set_matrix.py" "$D_R2" "$B/lb8-set-r2.jsonl" r2
  timeout 300 python3 "$S/set_matrix.py" "$D_MN" "$B/lb8-set-main.jsonl" main
  timeout 300 python3 "$S/set_matrix.py" "$D_PG" "$B/lb8-set-pg.jsonl" pg
  timeout 120 python3 "$S/pg_settings_dump.py" "$D_PG" "$B/lb8-pg-settings.jsonl"
  echo "=== diff oracle vs shipped list ==="
  timeout 60 python3 "$S/diff_settings.py" "$B/lb8-pg-settings.jsonl" \
    "$B/wt-review-limits-batch2/src/tests/pg_user_settable.txt" 2>&1 | tee "$B/lb8-settings-diff.txt"
  echo "=== analyze r2 vs pg ==="
  timeout 60 python3 "$S/analyze_set.py" "$B/lb8-set-r2.jsonl" "$B/lb8-set-pg.jsonl" 2>&1 | tee "$B/lb8-set-analysis-r2.txt"
  echo "=== analyze main vs pg ==="
  timeout 60 python3 "$S/analyze_set.py" "$B/lb8-set-main.jsonl" "$B/lb8-set-pg.jsonl" 2>&1 | tee "$B/lb8-set-analysis-main.txt"
  echo "=== startup/options/prepared/extended ==="
  for spec in "21700 r2 esuyo" "21701 main esuyo" "21710 pg postgres"; do
    set -- $spec
    timeout 120 python3 "$S/startup_probe8.py" "$1" "$2" "$3" esuyo 2>&1 | tee "$B/lb8-startup-$2.txt"
  done
}

stage_oracle() {
  for spec in "21700 r2 esuyo" "21701 main esuyo" "21710 pg postgres"; do
    set -- $spec
    timeout 300 python3 "$S/set_oracle_all.py" "host=127.0.0.1 port=$1 dbname=$3 user=esuyo" \
      "$B/lb8-oracle-$2.jsonl" "$2" "$B/lb8-pg-settings.jsonl" 2>&1 | tail -2
  done
  echo "=== analyze oracle r2 vs pg (vs main) ==="
  timeout 60 python3 "$S/analyze_oracle.py" "$B/lb8-oracle-r2.jsonl" "$B/lb8-oracle-pg.jsonl" "$B/lb8-oracle-main.jsonl" \
    2>&1 | tee "$B/lb8-oracle-analysis.txt"
}

stage_bound() {
  timeout 600 python3 "$S/bound_leak_probe.py" "$D_R2" r2 2>&1 | tee "$B/lb8-bound-r2.txt"
  echo "=== bound probe on main (comparison) ==="
  timeout 600 python3 "$S/bound_leak_probe.py" "$D_MN" main 2>&1 | tee "$B/lb8-bound-main.txt"
}

stage_clients() {
  PSQL=$PGBIN/psql
  JAVAC=$B/tools/jdk21/bin/javac
  JAVA=$B/tools/jdk21/bin/java
  JAR=$B/tools/postgresql-42.7.4.jar
  mkdir -p "$B/lb8-clients/classes"
  [ -x "$JAVAC" ] && timeout 180 "$JAVAC" -cp "$JAR" -d "$B/lb8-clients/classes" \
    "$B/wt-review-limits-batch2/src/scripts/JdbcCheck.java" \
    "$B/wt-review-limits-batch2/src/scripts/JdbcExtra.java" > "$B/lb8-clients/javac.log" 2>&1
  for spec in "21700 r2" "21701 main"; do
    set -- $spec
    echo "=== $2 psycopg ==="
    timeout 300 python3 "$B/wt-review-limits-batch2/src/scripts/check_psycopg.py" \
      "host=127.0.0.1 port=$1 dbname=esuyo user=esuyo password=x" 2>&1 | tail -6
    echo "=== $2 pipeline ==="
    timeout 300 python3 "$B/wt-review-limits-batch2/src/scripts/check_pipeline.py" "$1" 2>&1 | tail -6
    echo "=== $2 psql SET syntax ==="
    timeout 120 "$PSQL" -h 127.0.0.1 -p "$1" -U esuyo -d esuyo -X -v ON_ERROR_STOP=0 \
      -c "SET TIME ZONE 'UTC';" -c "SET NAMES 'UTF8';" -c "SET ROLE esuyo;" \
      -c "SET SESSION AUTHORIZATION esuyo;" -c "SET work_mem = '4MB';" \
      -c "SET synchronous_commit = off;" -c "SET client_encoding = UTF8;" \
      -c "SHOW client_encoding;" 2>&1
    echo "=== $2 JDBC ==="
    [ -x "$JAVA" ] && timeout 300 "$JAVA" -cp "$JAR:$B/lb8-clients/classes" JdbcCheck \
      127.0.0.1 "$1" esuyo x 2>&1 | tail -8
  done
}

killall() {
  for f in "$LOGS"/*.pid; do [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true; done
  pgrep -f 'lb8-(fixed|main)-server' | while read pid; do kill "$pid" 2>/dev/null || true; done
  pgrep -f 'lb8-pgdata' | while read pid; do kill "$pid" 2>/dev/null || true; done
  echo KILLED
}

case "${1:-}" in
  setup) setup;;
  set) stage_set;;
  oracle) stage_oracle;;
  bound) stage_bound;;
  clients) stage_clients;;
  kill) killall;;
  *) echo "usage: $0 {setup|set|oracle|bound|clients|kill}";;
esac
