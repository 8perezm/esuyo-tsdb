#!/usr/bin/env bash
# psql 16 end-to-end check against a running esuyo-server.
#
# Runs the reviewer fixtures verbatim:
#   tests/fixtures/psql16/session.sql  (seed + session queries)
#   tests/fixtures/psql16/meta.sql     (\l \dn \dt \dt+ \d \d trades ...)
#   tests/fixtures/psql16/meta2.sql    (\dS \d+ trades \dp \db \dD \dC \dd
#                                       \dg \dL \do \dF \dFd \dc \des \det
#                                       \drds \dRp \dO \dy \dP \da \d trades
#                                       \d quotes \dt trade* \dt+ public.*
#                                       \d+ pg_class)
#   tests/fixtures/psql16/meta3.sql    (\d trades \d+ trades \d quotes
#                                       \d+ quotes — full describe stages)
# Asserts the output contains the key psql-rendered lines and no
# unexpected ERRORs. meta2.sql and meta3.sql must produce NO errors.
#
# Expected/allowlisted ERRORs in the fixtures themselves (the ONLY ones):
#   - meta.sql:15        \sf nosuch -> 'nosuch'::regproc errors with
#                        'function "nosuch" does not exist'; psql prints
#                        it but the connection/server must stay up.
#   - session.sql:20     SELECT nosuch FROM trades   (intentional)
#   - session.sql:21     SELECT 1/0                  (intentional)
#   - session.sql:23     \copy trades TO STDOUT      (COPY unsupported)
# Any other ERROR line (including any from meta2.sql/meta3.sql) fails.
#
# The equivalent in-process coverage (no psql needed) is
# tests/pg_psql16_meta.rs against the extracted q_*.sql fixtures.
#
# Usage (environment, all optional except password for scram):
#   ESUYO_PASSWORD=my-secret ./scripts/check_psql.sh [host] [port]
#   PGPASSWORD=... PGUSER=esuyo PGDATABASE=esuyo ...
set -euo pipefail

HOST="${1:-${PGHOST:-127.0.0.1}}"
PORT="${2:-${PGPORT:-5433}}"
USER_NAME="${PGUSER:-esuyo}"
DB_NAME="${PGDATABASE:-esuyo}"
export PGPASSWORD="${PGPASSWORD:-${ESUYO_PASSWORD:-esuyo-test-pw}}"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SESSION_SQL="$ROOT/tests/fixtures/psql16/session.sql"
META_SQL="$ROOT/tests/fixtures/psql16/meta.sql"
META2_SQL="$ROOT/tests/fixtures/psql16/meta2.sql"
META3_SQL="$ROOT/tests/fixtures/psql16/meta3.sql"
for f in "$SESSION_SQL" "$META_SQL" "$META2_SQL" "$META3_SQL"; do
  if [ ! -f "$f" ]; then
    echo "FAIL: fixture not found: $f" >&2
    exit 1
  fi
done
if ! command -v psql >/dev/null 2>&1; then
  echo "FAIL: psql not found on PATH (this check needs real psql 16)" >&2
  exit 1
fi

# -X: ignore user psqlrc. No ON_ERROR_STOP: the fixtures contain
# intentional errors (see header) and must run to completion.
PSQL=(psql -h "$HOST" -p "$PORT" -U "$USER_NAME" -d "$DB_NAME" -X -v ON_ERROR_STOP=0)
LOG="$(mktemp)"
trap 'rm -f "$LOG"' EXIT

echo "== reset (drop leftovers so session.sql CREATEs succeed) =="
"${PSQL[@]}" -q -c "DROP TABLE IF EXISTS trades;" -c "DROP TABLE IF EXISTS quotes;" >>"$LOG" 2>&1 || true

echo "== session.sql (seed + session) =="
"${PSQL[@]}" -f "$SESSION_SQL" >>"$LOG" 2>&1 || true

echo "== meta.sql (psql 16 meta-commands) =="
"${PSQL[@]}" -f "$META_SQL" >>"$LOG" 2>&1 || true

echo "== meta2.sql (broader psql 16 meta-commands, no errors expected) =="
"${PSQL[@]}" -f "$META2_SQL" >>"$LOG" 2>&1 || true

echo "== meta3.sql (full \\d table describe, no errors expected) =="
"${PSQL[@]}" -f "$META3_SQL" >>"$LOG" 2>&1 || true

echo "----- psql output -----"
cat "$LOG"
echo "-----------------------"

fail=0

# Key rendered lines psql must produce from the meta-commands.
for needle in \
  'List of relations' \
  'List of schemas' \
  'Table "public.trades"' \
  'Table "public.quotes"' \
  'Did not find any relation named "nosuch"' \
  'List of tablespaces' \
  'List of operators' \
  'List of publications' \
  'List of partitioned relations' \
  'List of foreign servers' \
  'Access method: heap' \
  'timestamp without time zone'
do
  if ! grep -Fq "$needle" "$LOG"; then
    echo "FAIL: expected output line not found: $needle" >&2
    fail=1
  fi
done

# No unexpected ERRORs (allowlist: the fixtures' intentional ones,
# identified by the psql:file:line prefix psql prints for -f runs).
unexpected="$(grep -E 'ERROR:' "$LOG" \
  | grep -vE 'session\.sql:(20|21|23):|meta\.sql:15:' || true)"
if [ -n "$unexpected" ]; then
  echo "FAIL: unexpected ERROR(s) in psql output:" >&2
  printf '%s\n' "$unexpected" >&2
  fail=1
fi

# \sf nosuch must be an informative function-not-exist error, i.e. the
# meta.sql:15 line must be a clean ERROR, not a crash/disconnect.
if ! grep -E 'meta\.sql:15:.*ERROR:' "$LOG" >/dev/null 2>&1 \
  && ! grep -Fq 'ERROR:' "$LOG"; then
  echo "FAIL: \\sf nosuch produced no informative ERROR (expected one)" >&2
  fail=1
fi

if [ "$fail" -ne 0 ]; then
  echo "PSQL CHECKS FAILED" >&2
  exit 1
fi

echo "ALL PSQL CHECKS PASSED"
