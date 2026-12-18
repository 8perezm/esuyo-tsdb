#!/bin/bash
# F2 through the real psql client (simple query protocol) on ES SCRAM 22352.
# Captures WARNING / ROLLBACK recap notices and post-block state.
set -u
ROOT="$HOME/bench/wt-review-roles10-srv"
export LD_LIBRARY_PATH="$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
PSQL="$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin/psql"
OUT="$ROOT/run11/psql_f2.log"
{
echo "=== ES: CREATE ROLE in block with staged row, ROLLBACK ==="
PGPASSWORD=bootpw "$PSQL" -h 127.0.0.1 -p 22352 -U esuyo -d esuyo -v ON_ERROR_STOP=0 <<'SQL'
DROP ROLE IF EXISTS psqlf2;
BEGIN;
INSERT INTO t10 VALUES (90, 'before');
CREATE ROLE psqlf2 LOGIN PASSWORD 'F2!Passw0rd1';
ROLLBACK;
SELECT rolname FROM pg_roles WHERE rolname='psqlf2';
SELECT secret FROM t10 WHERE id=90;
SQL
echo "=== ES: staged row AFTER ddl rolls back ==="
PGPASSWORD=bootpw "$PSQL" -h 127.0.0.1 -p 22352 -U esuyo -d esuyo -v ON_ERROR_STOP=0 <<'SQL'
BEGIN;
ALTER ROLE psqlf2 CONNECTION LIMIT 5;
INSERT INTO t10 VALUES (91, 'after');
ROLLBACK;
SELECT rolconnlimit FROM pg_roles WHERE rolname='psqlf2';
SELECT secret FROM t10 WHERE id=91;
SQL
echo "=== PG 18.7 oracle: same block ==="
PGPASSWORD='PgMiguel!Passw0rd1' "$PSQL" -h 127.0.0.1 -p 22351 -U miguel -d postgres -v ON_ERROR_STOP=0 <<'SQL'
DROP ROLE IF EXISTS psqlf2;
BEGIN;
INSERT INTO t10 VALUES (90, 'before');
CREATE ROLE psqlf2 LOGIN PASSWORD 'F2!Passw0rd1';
ROLLBACK;
SELECT rolname FROM pg_roles WHERE rolname='psqlf2';
SELECT secret FROM t10 WHERE id=90;
SQL
} > "$OUT" 2>&1
echo "PSQL_F2_LOG=$OUT"
grep -ic "not covered" "$OUT" | sed 's/^/not_covered_count=/'
grep -ic "remain applied" "$OUT" | sed 's/^/recap_count=/'
cat "$OUT"
