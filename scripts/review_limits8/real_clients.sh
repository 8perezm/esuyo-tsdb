#!/bin/bash
# Real-client checks against fixed (21300) and main (21301) on the server.
set -u
B=$HOME/bench
S=$B/wt-review-limits-batch-srv/src/scripts
export PYTHONPATH="$B/pyclient"
export LD_LIBRARY_PATH="$B/tools/pgserver/usr/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}"
PSQL=$B/tools/pgserver/usr/lib/postgresql/18/bin/psql
JAVAC=$B/tools/jdk21/bin/javac
JAVA=$B/tools/jdk21/bin/java
JAR=$B/tools/postgresql-42.7.4.jar

mkdir -p "$B/lb-clients/classes"
timeout 180 "$JAVAC" -cp "$JAR" -d "$B/lb-clients/classes" "$S/JdbcCheck.java" "$S/JdbcExtra.java" \
  > "$B/lb-clients/javac.log" 2>&1 || { echo JAVAC_FAIL; tail -20 "$B/lb-clients/javac.log"; }

for port in 21300 21301; do
  label=fixed; [ "$port" = 21301 ] && label=main
  echo "=== $label ($port) check_psycopg ==="
  timeout 300 python3 "$S/check_psycopg.py" \
    "host=127.0.0.1 port=$port dbname=esuyo user=esuyo password=x" 2>&1 | tail -8
  echo "psycopg_rc=${PIPESTATUS[0]}"
  echo "=== $label ($port) check_pipeline ==="
  timeout 300 python3 "$S/check_pipeline.py" "$port" 2>&1 | tail -6
  echo "pipeline_rc=${PIPESTATUS[0]}"
  echo "=== $label ($port) psql SET syntax ==="
  timeout 120 "$PSQL" -h 127.0.0.1 -p "$port" -U esuyo -d esuyo -X -v ON_ERROR_STOP=0 \
    -c "SET TIME ZONE 'UTC';" \
    -c "SET NAMES 'UTF8';" \
    -c "SET ROLE esuyo;" \
    -c "SET SESSION AUTHORIZATION esuyo;" \
    -c "SET work_mem = '4MB';" \
    -c "SET synchronous_commit = off;" \
    -c "SET client_encoding = UTF8;" \
    -c "SHOW client_encoding;" 2>&1
  echo "=== $label ($port) JDBC ==="
  timeout 300 "$JAVA" -cp "$JAR:$B/lb-clients/classes" JdbcCheck 127.0.0.1 "$port" esuyo x 2>&1 | tail -8
  echo "jdbc_rc=${PIPESTATUS[0]}"
done
