#!/usr/bin/env bash
# Real psql 18 / 16 meta-command + pg_dump review.
# Usage: review_psql.sh HOST PORT USER DB LABEL [MODE]
set -u
HOST="$1"; PORT="$2"; USER="$3"; DB="$4"; LABEL="$5"; MODE="${6:-shared}"
T="$HOME/bench/tools"
PSQL="${PSQL:-$T/pgclient/usr/lib/postgresql/18/bin/psql}"
PSQL16="$T/pgclient/usr/lib/postgresql/16/bin/psql"
export LD_LIBRARY_PATH="$T/libpq/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PGPASSWORD="${PGPASSWORD:-esuyo-test-pw}"
OUTD="$(cd "$(dirname "$0")" && pwd)"
SQLDIR="${SQLDIR:-$HOME/bench/wt-review-catalog3-srv}"

run() {
  local label="$1"; shift
  echo "--- $label ---"
  timeout 25 "$@" 2>&1
  echo "[exit=$?]"
}

echo "### PSQL $LABEL port=$PORT psql=$(basename "$(dirname "$(dirname "$PSQL")")")"
"$PSQL" --version 2>&1

# setup fixtures (same SQL for both where MODE=shared)
"$PSQL" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -X -q -v ON_ERROR_STOP=0 <<'SQL' 2>&1
DROP TABLE IF EXISTS rv_child;
DROP TABLE IF EXISTS rv_parent;
DROP TABLE IF EXISTS rv_pk2;
DROP TABLE IF EXISTS rv_pk3;
DROP TABLE IF EXISTS rv_nopk;
DROP TABLE IF EXISTS rv_types;
DROP TABLE IF EXISTS rv_copy;
DROP TABLE IF EXISTS rv_orm;
DROP TABLE IF EXISTS "RvMixed";
DROP TABLE IF EXISTS rv_interval_test;
DROP TABLE IF EXISTS rv_bytea_test;
DROP TABLE IF EXISTS rv_uniq_test;
DROP TABLE IF EXISTS rv_check_test;
CREATE TABLE rv_pk2 (ts TIMESTAMP, a BIGINT, b TEXT, val DOUBLE PRECISION, PRIMARY KEY (a, b));
CREATE TABLE rv_pk3 (x SMALLINT, y BIGINT, z TEXT, note TEXT, PRIMARY KEY (x, z, y));
CREATE TABLE rv_nopk (id INT, note TEXT);
CREATE TABLE "RvMixed" ("Id" BIGINT PRIMARY KEY, "MixedCol" TEXT, "Select" INT);
CREATE TABLE rv_types (id BIGINT PRIMARY KEY, c_small SMALLINT, c_int INT, c_big BIGINT, c_bool BOOLEAN, c_real REAL, c_dbl DOUBLE PRECISION, c_num NUMERIC, c_num2 NUMERIC(12,3), c_text TEXT, c_varchar VARCHAR(20), c_char CHAR(3), c_date DATE, c_time TIME, c_ts TIMESTAMP, c_tstz TIMESTAMPTZ, c_uuid UUID, c_json JSON, c_jsonb JSONB, c_arr TEXT[], c_iarr BIGINT[]);
CREATE TABLE rv_parent (id BIGINT PRIMARY KEY, code TEXT, n INT);
CREATE TABLE rv_child (cid BIGINT PRIMARY KEY, pid BIGINT REFERENCES rv_parent(id), note TEXT);
CREATE TABLE rv_copy (a BIGINT, b TEXT);
CREATE TABLE rv_orm (id BIGINT, seq INT, name TEXT, amount NUMERIC(10,2), PRIMARY KEY (id, seq));
CREATE TABLE rv_interval_test (id BIGINT PRIMARY KEY, c_interval INTERVAL);
CREATE TABLE rv_bytea_test (id BIGINT PRIMARY KEY, c_bytea BYTEA);
CREATE TABLE rv_uniq_test (id BIGINT PRIMARY KEY, code TEXT UNIQUE);
CREATE TABLE rv_check_test (id BIGINT PRIMARY KEY, n INT CHECK (n > 0));
CREATE UNIQUE INDEX rv_child_cid_uidx ON rv_child (cid);
CREATE INDEX rv_child_pid_idx ON rv_child (pid);
INSERT INTO rv_parent VALUES (1,'p',5);
INSERT INTO rv_child VALUES (10,1,'c');
INSERT INTO rv_pk2 VALUES ('2026-12-15 10:00:00', 1, 'b', 1.5);
INSERT INTO rv_copy VALUES (1,'one'),(2,'two');
SQL

base=("$PSQL" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -X -P pager=off -v ON_ERROR_STOP=0)
for cmd in '\dt' '\dv' '\di' '\ds' '\dn' '\dn+' '\dT' '\df' '\du' '\dg' '\l' '\dx' '\dp' '\z' \
           '\d rv_pk2' '\d+ rv_pk2' '\d rv_pk3' '\d+ rv_pk3' '\d rv_types' '\d rv_nopk' \
           '\d rv_parent' '\d rv_child' '\d "RvMixed"' '\d rv_orm' '\d nosuch_table' \
           '\dS pg_class' '\dT+ text' '\dD' '\dC' '\db' '\dt+ rv_*' '\d+ rv_*'; do
  run "psql $cmd" timeout 25 "${base[@]}" -c "$cmd"
done

# -E echo hidden queries for \d and \dt
run "psql -E \\d rv_pk2" timeout 25 "$PSQL" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -X -P pager=off -E -c '\d rv_pk2'
run "psql -E \\dt" timeout 25 "$PSQL" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -X -P pager=off -E -c '\dt'

# \gdesc, \gset
echo "--- psql \\gdesc ---"
timeout 25 "$PSQL" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -X -P pager=off <<'SQL' 2>&1
SELECT 1 AS a, 'x'::text AS b, 1.5::numeric AS c
\gdesc
SELECT 1 AS v
\gset
\echo gset v=:v
SQL

# \copy (file-based, STDOUT and FROM)
mkdir -p "$SQLDIR/tmpcopy"
printf '10\tten\n11\t\\N\n' > "$SQLDIR/tmpcopy/rv.csv"
run "psql \\copy in" timeout 25 "${base[@]}" -c "\\copy rv_copy (a,b) FROM '$SQLDIR/tmpcopy/rv.csv'"
run "psql \\copy out" timeout 25 "${base[@]}" -c "\\copy rv_copy TO STDOUT"
run "psql \\copy table out" timeout 25 "${base[@]}" -c "\\copy rv_copy TO '$SQLDIR/tmpcopy/out_$LABEL.csv'"

# \watch: start, let it tick, timeout kills psql (expected exit 124).
echo "--- psql \\watch ---"
printf 'SELECT 1 AS w;\n\\watch 1\n' > "$SQLDIR/tmpcopy/watch.sql"
timeout 3 "$PSQL" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -X -P pager=off -f "$SQLDIR/tmpcopy/watch.sql" 2>&1 | head -40
echo "[watch exit=${PIPESTATUS[0]}]"

# psql 16 subset for compatibility
if [ -x "$PSQL16" ]; then
  echo "--- psql16 subset ---"
  for cmd in '\d rv_pk2' '\d rv_types' '\dt'; do
    echo "--- psql16 $cmd ---"
    timeout 25 "$PSQL16" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -X -P pager=off -c "$cmd" 2>&1
    echo "[exit=$?]"
  done
fi

# pg_dump schema-only and pg_dumpall --globals-only
PGDUMP="$T/pgclient/usr/lib/postgresql/18/bin/pg_dump"
PGDUMPALL="$T/pgclient/usr/lib/postgresql/18/bin/pg_dumpall"
echo "--- pg_dump -s ---"
timeout 40 "$PGDUMP" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -s --no-owner --no-privileges -f "$SQLDIR/tmpcopy/schema_$LABEL.sql" 2>&1
echo "[exit=$?]"
if [ -f "$SQLDIR/tmpcopy/schema_$LABEL.sql" ]; then
  echo "pg_dump bytes=$(wc -c < "$SQLDIR/tmpcopy/schema_$LABEL.sql")"
  head -60 "$SQLDIR/tmpcopy/schema_$LABEL.sql"
fi
echo "--- pg_dumpall --globals-only ---"
timeout 40 "$PGDUMPALL" -h "$HOST" -p "$PORT" -U "$USER" --globals-only -f "$SQLDIR/tmpcopy/globals_$LABEL.sql" 2>&1
echo "[exit=$?]"
if [ -f "$SQLDIR/tmpcopy/globals_$LABEL.sql" ]; then
  echo "pg_dumpall bytes=$(wc -c < "$SQLDIR/tmpcopy/globals_$LABEL.sql")"
  head -40 "$SQLDIR/tmpcopy/globals_$LABEL.sql"
fi

# Table plus/describe for esuyo-specific CLUSTER BY/keyed if MODE=esuyo
if [ "$MODE" = "esuyo" ]; then
  echo "--- esuyo-specific keyed/clustered ---"
  "$PSQL" -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -X -q -v ON_ERROR_STOP=0 <<'SQL' 2>&1
DROP TABLE IF EXISTS rv_keyed;
DROP TABLE IF EXISTS rv_cl;
CREATE TABLE rv_keyed (ts TIMESTAMP, a LONG, b SYMBOL, PRIMARY KEY (a, b));
CREATE TABLE rv_cl (ts TIMESTAMP, sym SYMBOL, v LONG) CLUSTER BY (sym);
SQL
  for cmd in '\d rv_keyed' '\d+ rv_keyed' '\d rv_cl' '\d+ rv_cl'; do
    run "esuyo $cmd" timeout 25 "${base[@]}" -c "$cmd"
  done
fi
echo "PSQL DONE"
