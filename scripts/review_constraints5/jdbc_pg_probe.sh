#!/usr/bin/env bash
# pgjdbc DatabaseMetaData against PG18.7 oracle (control for getIndexInfo). Port 22960.
set -u
W=$HOME/bench/wt-review-constraints4-srv
BASE=$HOME/bench/tools/pgserver
export LD_LIBRARY_PATH=$BASE/usr/lib/x86_64-linux-gnu:$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
PGBIN=$BASE/usr/lib/postgresql/18/bin
PGDATA=$W/pgdata2; PGPORT=22960
JDK=$HOME/bench/tools/jdk21; JAR=$HOME/bench/tools/postgresql-42.7.4.jar
PSQL=$BASE/usr/lib/postgresql/18/bin/psql
"$PGBIN/pg_ctl" -D "$PGDATA" -l "$W/pg2.log" -o "-p $PGPORT" start -w || { tail -20 "$W/pg2.log"; exit 1; }
"$PSQL" -h 127.0.0.1 -p $PGPORT -U postgres -d postgres -v ON_ERROR_STOP=1 <<'SQL' > "$W/client/jdbc_pg_create.log" 2>&1
CREATE TABLE catjdbc (ts TIMESTAMP, id BIGINT, code BIGINT NOT NULL, val BIGINT, PRIMARY KEY (id), CHECK (val > 0));
CREATE UNIQUE INDEX catjdbc_code_key ON catjdbc (code);
SQL
cd "$W/src/scripts/review_constraints2"
"$JDK/bin/java" -cp ".:$JAR" CatalogProbe2 \
  "jdbc:postgresql://127.0.0.1:$PGPORT/postgres" postgres "" catjdbc \
  > "$W/client/jdbc_pg_probe.out" 2>"$W/client/jdbc_pg_probe.err"
echo "JAVA_RC=$?" >> "$W/client/jdbc_pg_probe.out"
"$PGBIN/pg_ctl" -D "$PGDATA" stop -m fast >/dev/null 2>&1
echo "JDBC_PG_DONE"
