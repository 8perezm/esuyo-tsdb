#!/usr/bin/env bash
# Start one server on a loopback port, run psql / psycopg / SQLAlchemy /
# asyncpg / pgjdbc checks, then kill ONLY that server. Run on the Linux
# benchmark host (user-space tools under ~/bench/tools).
set -u
BIN="${BIN:-$HOME/bench/wt-catalog-fix/esuyo-server}"
PORT="${PORT:-18740}"
D="$HOME/bench/wt-catalog-fix"
T="$HOME/bench/tools"
H="$(cd "$(dirname "$0")" && pwd)"
LOG="$D/catfix_real_clients_srv.log"
mkdir -p "$D/dd_real_clients"
printf 'review-catalog2-secret-1234567890\n' > "$D/pw.txt"
"$BIN" --data-dir "$D/dd_real_clients" --listen "127.0.0.1:${PORT}" \
  --auth trust --password-file "$D/pw.txt" --max-connections 400 >"$LOG" 2>&1 &
PID=$!
cleanup() {
  kill "$PID" 2>/dev/null || true
  for _ in $(seq 1 50); do kill -0 "$PID" 2>/dev/null || break; sleep 0.1; done
  kill -9 "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM
python3 - "$PORT" <<'PYEOF'
import socket, sys, time
p = int(sys.argv[1]); end = time.time() + 30
while time.time() < end:
    try:
        s = socket.create_connection(("127.0.0.1", p), 0.2); s.close(); break
    except OSError:
        time.sleep(0.05)
else:
    print("SERVER DID NOT START", file=sys.stderr); sys.exit(99)
PYEOF
[ $? -ne 0 ] && { echo "SERVER START FAILED"; cat "$LOG"; exit 99; }

# Prefer a real psql 18 if one was installed under ~/bench/tools; fall
# back to the psql 16 release already present.
if [ -x "$T/pgclient/usr/lib/postgresql/18/bin/psql" ]; then
  PSQL="${PSQL:-$T/pgclient/usr/lib/postgresql/18/bin/psql}"
else
  PSQL="${PSQL:-$T/pgclient/usr/lib/postgresql/16/bin/psql}"
fi
export PATH="$T/jdk21/bin:$PATH"
export LD_LIBRARY_PATH="$T/libpq/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PGPASSWORD=review-catalog2-secret-1234567890
echo "=== SETUP TABLES (before psql introspection) ==="
"$PSQL" -h 127.0.0.1 -p "$PORT" -U esuyo -d esuyo -c \
  "CREATE TABLE IF NOT EXISTS trades (ts TIMESTAMP, id LONG PRIMARY KEY, sym SYMBOL)" 2>&1
"$PSQL" -h 127.0.0.1 -p "$PORT" -U esuyo -d esuyo -c \
  "CREATE TABLE IF NOT EXISTS noix (ts TIMESTAMP, v LONG)" 2>&1
# Keyed (2-column PK) and CLUSTER BY tables for psql meta-command checks.
"$PSQL" -h 127.0.0.1 -p "$PORT" -U esuyo -d esuyo -c \
  "CREATE TABLE IF NOT EXISTS keyed (ts TIMESTAMP, a LONG, b SYMBOL, PRIMARY KEY (a, b))" 2>&1
"$PSQL" -h 127.0.0.1 -p "$PORT" -U esuyo -d esuyo -c \
  "CREATE TABLE IF NOT EXISTS cl (ts TIMESTAMP, sym SYMBOL, v LONG) CLUSTER BY (sym)" 2>&1
# CREATE VIEW IF NOT EXISTS is not a supported spelling; the view already
# existing from a prior run is fine, so silence that setup-only error.
"$PSQL" -h 127.0.0.1 -p "$PORT" -U esuyo -d esuyo -c \
  "CREATE VIEW IF NOT EXISTS vw_trades AS SELECT ts, id FROM trades" >/dev/null 2>&1 || true

echo "=== PSQL META-COMMANDS ==="
for cmd in '\dt' '\dv' '\di' '\d trades' '\d keyed' '\d+ keyed' '\d cl' '\d+ cl' '\d+' '\df' '\l' '\dn' '\du'; do
  echo "--- $cmd ---"
  timeout 30 "$PSQL" -h 127.0.0.1 -p "$PORT" -U esuyo -d esuyo -c "$cmd" 2>&1 | head -25
done

echo "=== PSYCOPG ==="
PYTHONPATH="$HOME/bench/pyclient" timeout 60 python3 "$H/check_psycopg.py" "$PORT" 2>&1

echo "=== SQLALCHEMY ==="
PYTHONPATH="$T/pylib:$HOME/bench/pyclient" timeout 120 python3 "$H/check_sqlalchemy.py" "$PORT" 2>&1

echo "=== ASYNCPG ==="
PYTHONPATH="$T/pylib" timeout 120 python3 "$H/check_asyncpg.py" "$PORT" 2>&1

echo "=== PGJDBC ==="
mkdir -p "$D/jdbc"
cp "$T/postgresql-42.7.4.jar" "$D/jdbc/postgresql.jar" 2>/dev/null || true
(cd "$D/jdbc" && javac -d . -cp postgresql.jar "$H/JdbcCheck.java" && \
 timeout 120 java -cp .:postgresql.jar JdbcCheck "$PORT") 2>&1

echo "ALL CLIENTS DONE"
