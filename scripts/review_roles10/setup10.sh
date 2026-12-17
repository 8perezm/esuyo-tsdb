#!/bin/bash
# Round-10 review: fresh PG 18.7 oracle (--locale=C, scram-first hba) and
# ES branch release servers. Run on the SERVER under the worktree.
# Ports 22251..22255.  Every server runs under timeout; stop by PID at end.
set -u
ROOT="$HOME/bench/wt-review-roles9-srv"
BIN="$ROOT/target/release/esuyo-server"
PGROOT="$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin"
PGLIB="$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
export LD_LIBRARY_PATH="$PGLIB${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
RUN="$ROOT/run10"
mkdir -p "$RUN"

# ---------------- fresh PostgreSQL 18.7 oracle on 22251 ----------------
# kill any stale oracle/pids we started earlier (by port, our own range only)
for p in 22251 22252 22253 22254 22255; do
  fuser -k ${p}/tcp >/dev/null 2>&1 || true
done
sleep 1
rm -rf "$RUN/pgdata" "$RUN/es_scram" "$RUN/es_trust"
mkdir -p "$RUN/pgdata"

"$PGROOT/initdb" -D "$RUN/pgdata" --locale=C -U miguel -A trust --no-instructions \
   >"$RUN/pg_initdb.log" 2>&1 || { cat "$RUN/pg_initdb.log"; exit 1; }
{
  echo "listen_addresses='127.0.0.1'"
  echo "port=22251"
  echo "unix_socket_directories=''"
  echo "fsync=off"
  echo "synchronous_commit=off"
  echo "max_connections=100"
} >> "$RUN/pgdata/postgresql.conf"

nohup timeout 5400 "$PGROOT/postgres" -D "$RUN/pgdata" >"$RUN/pg.log" 2>&1 &
echo $! > "$RUN/pg.pid"
for i in $(seq 1 30); do
  "$PGROOT/pg_isready" -h 127.0.0.1 -p 22251 >/dev/null 2>&1 && break
  sleep 0.3
done

# bootstrap roles + passwords while trust auth is active
PSQL="$PGROOT/psql"
"$PSQL" -h 127.0.0.1 -p 22251 -U miguel -d postgres -v ON_ERROR_STOP=1 -q <<'SQL' || exit 1
ALTER USER miguel PASSWORD 'PgMiguel!Passw0rd1';
DROP ROLE IF EXISTS cr10;
DROP ROLE IF EXISTS plain10;
DROP ROLE IF EXISTS ro10;
DROP ROLE IF EXISTS su2;
CREATE ROLE cr10 LOGIN CREATEROLE PASSWORD 'Role10!Passw0rd1';
CREATE ROLE plain10 LOGIN PASSWORD 'Role10!Passw0rd1';
CREATE ROLE ro10 LOGIN PASSWORD 'Role10!Passw0rd1';
CREATE ROLE su2 LOGIN SUPERUSER PASSWORD 'Su2!Passw0rd1';
CREATE TABLE t10(id int primary key, secret text);
INSERT INTO t10 VALUES (1,'alpha'),(2,'beta'),(3,'gamma');
GRANT SELECT(id) ON t10 TO ro10;
GRANT SELECT, INSERT, UPDATE, DELETE ON t10 TO plain10;
SQL

# switch to scram-first pg_hba
cat > "$RUN/pgdata/pg_hba.conf" <<'HBA'
# TYPE  DATABASE  USER  ADDRESS          METHOD
local   all       all                    trust
host    all       all   127.0.0.1/32     scram-sha-256
host    all       all   ::1/128          scram-sha-256
HBA
"$PGROOT/pg_ctl" -D "$RUN/pgdata" reload >/dev/null 2>&1 || true
sleep 0.5

# ---------------- ES SCRAM target on 22252 ----------------
printf 'bootpw\n' > "$RUN/es_pw"
nohup timeout 5400 "$BIN" --data-dir "$RUN/es_scram" --listen 127.0.0.1:22252 \
   --auth scram --user esuyo --password-file "$RUN/es_pw" \
   --repl-listen off >"$RUN/es_scram.log" 2>&1 &
echo $! > "$RUN/es_scram.pid"
# ---------------- ES trust target on 22253 ----------------
nohup timeout 5400 "$BIN" --data-dir "$RUN/es_trust" --listen 127.0.0.1:22253 \
   --auth trust --user esuyo --repl-listen off >"$RUN/es_trust.log" 2>&1 &
echo $! > "$RUN/es_trust.pid"

sleep 2
# create ES roles + table, mirroring PG
PYTHONPATH="$HOME/bench/pyclient" python3 - <<'PY' || exit 1
import psycopg, time
def conn(port, user, pw=None):
    s=f"host=127.0.0.1 port={port} user={user} dbname=esuyo connect_timeout=4"
    if pw: s+=f" password={pw}"
    return psycopg.connect(s, autocommit=True)
c=None
for i in range(30):
    try:
        c=conn(22252,"esuyo","bootpw"); break
    except Exception:
        time.sleep(0.3)
if c is None: raise SystemExit("cannot connect to ES 22252")
def run(sql):
    try:
        cur=c.cursor(); cur.execute(sql)
        return "ok"
    except Exception as e:
        return f"err {str(e).splitlines()[0][:120]}"
for sql in [
  "CREATE ROLE cr10 LOGIN CREATEROLE PASSWORD 'Role10!Passw0rd1'",
  "CREATE ROLE plain10 LOGIN PASSWORD 'Role10!Passw0rd1'",
  "CREATE ROLE ro10 LOGIN PASSWORD 'Role10!Passw0rd1'",
  "CREATE ROLE su2 LOGIN SUPERUSER PASSWORD 'Su2!Passw0rd1'",
  "CREATE TABLE t10(id int primary key, secret text)",
  "INSERT INTO t10 VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
  "GRANT SELECT(id) ON t10 TO ro10",
  "GRANT SELECT, INSERT, UPDATE, DELETE ON t10 TO plain10",
]:
    print(run(sql))
c.close()
PY

echo "READY pg=$(cat $RUN/pg.pid) es_scram=$(cat $RUN/es_scram.pid) es_trust=$(cat $RUN/es_trust.pid)"
"$PGROOT/pg_isready" -h 127.0.0.1 -p 22251
