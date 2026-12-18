#!/usr/bin/env bash
# pgjdbc DatabaseMetaData probe on the branch. Port 22963.
set -u
W=$HOME/bench/wt-review-constraints4-srv
BIN=$W/target/debug/esuyo-server
DD=$W/jdata; LOG=$W/jdbc_srv.log; PG=22963
JDK=$HOME/bench/tools/jdk21
JAR=$HOME/bench/tools/postgresql-42.7.4.jar
export LD_LIBRARY_PATH=$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu
PSQL=$HOME/bench/tools/pgclient/usr/lib/postgresql/18/bin/psql
mkdir -p "$DD" "$W/client"
nohup "$BIN" --data-dir "$DD" --listen "127.0.0.1:$PG" --auth trust --user esuyo --max-connections 200 > "$LOG" 2>&1 &
PID=$!
for i in $(seq 1 100); do "$PSQL" -X -q -h 127.0.0.1 -p $PG -U esuyo -d esuyo -c "SELECT 1" >/dev/null 2>&1 && break; sleep 0.2; done
"$PSQL" -X -q -h 127.0.0.1 -p $PG -U esuyo -d esuyo -v ON_ERROR_STOP=1 -c \
 "CREATE TABLE catjdbc (ts TIMESTAMP, id LONG, code LONG NOT NULL, val LONG, PRIMARY KEY (id), CHECK (val > 0))" \
 > "$W/client/jdbc_create.log" 2>&1
"$PSQL" -X -q -h 127.0.0.1 -p $PG -U esuyo -d esuyo -v ON_ERROR_STOP=1 -c \
 "CREATE UNIQUE INDEX catjdbc_code_key ON catjdbc (code)" >> "$W/client/jdbc_create.log" 2>&1
cd "$W/src/scripts/review_constraints2"
"$JDK/bin/javac" -cp "$JAR" CatalogProbe2.java > "$W/client/jdbc_compile.log" 2>&1
"$JDK/bin/java" -cp ".:$JAR" CatalogProbe2 \
  "jdbc:postgresql://127.0.0.1:$PG/esuyo" esuyo "" catjdbc \
  > "$W/client/jdbc_probe.out" 2>"$W/client/jdbc_probe.err"
echo "JAVA_RC=$?" >> "$W/client/jdbc_probe.out"
kill "$PID" 2>/dev/null; wait "$PID" 2>/dev/null
echo "JDBC_PROBE_DONE"
