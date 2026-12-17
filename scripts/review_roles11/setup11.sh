#!/bin/bash
# Round-11 independent review: fresh PG 18.7 oracle + ES targets + gateway.
# Run on the SERVER under ~/bench/wt-review-roles10-srv.
# Ports: 22351 PG, 22352 ES SCRAM, 22353 ES trust, 22354 leader, 22355 gateway, 22362 repl.
# Every server runs under timeout; stop by recorded PID at the end.
set -u
ROOT="$HOME/bench/wt-review-roles10-srv"
BIN="$ROOT/target/debug/esuyo-server"
GW="$ROOT/target/debug/esuyo-gateway"
PGROOT="$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin"
PGLIB="$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
export LD_LIBRARY_PATH="$PGLIB${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
RUN="$ROOT/run11"
mkdir -p "$RUN"

for p in 22351 22352 22353 22354 22355 22356 22357 22358 22362; do fuser -k ${p}/tcp >/dev/null 2>&1 || true; done
sleep 1
rm -rf "$RUN/pgdata" "$RUN/es_scram" "$RUN/es_trust" "$RUN/es_md5" "$RUN/es_clear" "$RUN/gw"
mkdir -p "$RUN/pgdata"

# ---- PostgreSQL 18.7 oracle ----
"$PGROOT/initdb" -D "$RUN/pgdata" --locale=C -U miguel -A trust --no-instructions \
   >"$RUN/pg_initdb.log" 2>&1 || { cat "$RUN/pg_initdb.log"; exit 1; }
{
  echo "listen_addresses='127.0.0.1'"
  echo "port=22351"
  echo "unix_socket_directories=''"
  echo "fsync=off"
  echo "synchronous_commit=off"
  echo "max_connections=100"
} >> "$RUN/pgdata/postgresql.conf"
nohup timeout 5400 "$PGROOT/postgres" -D "$RUN/pgdata" >"$RUN/pg.log" 2>&1 &
echo $! > "$RUN/pg.pid"
for i in $(seq 1 40); do "$PGROOT/pg_isready" -h 127.0.0.1 -p 22351 >/dev/null 2>&1 && break; sleep 0.3; done
PSQL="$PGROOT/psql"
"$PSQL" -h 127.0.0.1 -p 22351 -U miguel -d postgres -v ON_ERROR_STOP=1 -q <<'SQL' || exit 1
ALTER USER miguel PASSWORD 'PgMiguel!Passw0rd1';
DROP ROLE IF EXISTS cr10;
DROP ROLE IF EXISTS plain10;
DROP ROLE IF EXISTS ro10;
DROP ROLE IF EXISTS gwro;
DROP ROLE IF EXISTS dml10;
DROP ROLE IF EXISTS su2;
CREATE ROLE cr10 LOGIN CREATEROLE PASSWORD 'Role10!Passw0rd1';
CREATE ROLE plain10 LOGIN PASSWORD 'Role10!Passw0rd1';
CREATE ROLE ro10 LOGIN PASSWORD 'Role10!Passw0rd1';
CREATE ROLE gwro LOGIN PASSWORD 'Role10!Passw0rd1';
CREATE ROLE dml10 LOGIN PASSWORD 'Role10!Passw0rd1';
CREATE ROLE su2 LOGIN SUPERUSER PASSWORD 'Su2!Passw0rd1';
CREATE TABLE t10(id int primary key, secret text);
INSERT INTO t10 VALUES (1,'alpha'),(2,'beta'),(3,'gamma');
GRANT SELECT(id) ON t10 TO ro10;
GRANT SELECT, INSERT, UPDATE, DELETE ON t10 TO dml10;
GRANT SELECT ON t10 TO gwro;
GRANT SELECT, INSERT, UPDATE, DELETE ON t10 TO plain10;
GRANT CREATE ON SCHEMA public TO PUBLIC;
SQL
cat > "$RUN/pgdata/pg_hba.conf" <<'HBA'
local   all       all                    trust
host    all       all   127.0.0.1/32     scram-sha-256
host    all       all   ::1/128          scram-sha-256
HBA
"$PGROOT/pg_ctl" -D "$RUN/pgdata" reload >/dev/null 2>&1 || true
sleep 0.5

# ---- ES SCRAM 22352 / trust 22353 ----
printf 'bootpw\n' > "$RUN/es_pw"
nohup timeout 5400 "$BIN" --data-dir "$RUN/es_scram" --listen 127.0.0.1:22352 \
   --auth scram --user esuyo --password-file "$RUN/es_pw" \
   --repl-listen off >"$RUN/es_scram.log" 2>&1 &
echo $! > "$RUN/es_scram.pid"
nohup timeout 5400 "$BIN" --data-dir "$RUN/es_trust" --listen 127.0.0.1:22353 \
   --auth trust --user esuyo --repl-listen off >"$RUN/es_trust.log" 2>&1 &
echo $! > "$RUN/es_trust.pid"
# dedicated md5 / cleartext servers for R9-1 probe (fresh data dirs)
nohup timeout 5400 "$BIN" --data-dir "$RUN/es_md5" --listen 127.0.0.1:22356 \
   --auth md5 --user esuyo --password-file "$RUN/es_pw" \
   --repl-listen off >"$RUN/es_md5.log" 2>&1 &
echo $! > "$RUN/es_md5.pid"
nohup timeout 5400 "$BIN" --data-dir "$RUN/es_clear" --listen 127.0.0.1:22357 \
   --auth cleartext --user esuyo --password-file "$RUN/es_pw" \
   --repl-listen off >"$RUN/es_clear.log" 2>&1 &
echo $! > "$RUN/es_clear.pid"
sleep 2
PYTHONPATH="$HOME/bench/pyclient" python3 - <<'PY' || exit 1
import psycopg, time
def conn(port, user, pw=None):
    s=f"host=127.0.0.1 port={port} user={user} dbname=esuyo connect_timeout=4"
    if pw: s+=f" password={pw}"
    return psycopg.connect(s, autocommit=True)
c=None
for i in range(40):
    try: c=conn(22352,"esuyo","bootpw"); break
    except Exception: time.sleep(0.3)
if c is None: raise SystemExit("cannot connect to ES 22352")
def run(sql):
    try:
        c.cursor().execute(sql); return "ok"
    except Exception as e: return "err "+str(e).splitlines()[0][:120]
for sql in [
  "CREATE ROLE cr10 LOGIN CREATEROLE PASSWORD 'Role10!Passw0rd1'",
  "CREATE ROLE plain10 LOGIN PASSWORD 'Role10!Passw0rd1'",
  "CREATE ROLE ro10 LOGIN PASSWORD 'Role10!Passw0rd1'",
  "CREATE ROLE gwro LOGIN PASSWORD 'Role10!Passw0rd1'",
  "CREATE ROLE dml10 LOGIN PASSWORD 'Role10!Passw0rd1'",
  "CREATE ROLE su2 LOGIN SUPERUSER PASSWORD 'Su2!Passw0rd1'",
  "CREATE TABLE t10(id int primary key, secret text)",
  "INSERT INTO t10 VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
  "GRANT SELECT(id) ON t10 TO ro10",
  "GRANT SELECT, INSERT, UPDATE, DELETE ON t10 TO dml10",
  "GRANT SELECT ON t10 TO gwro",
  "GRANT SELECT, INSERT, UPDATE, DELETE ON t10 TO plain10",
]:
    print(run(sql), sql[:48])
c.close()
PY

# ----Gateway leader + gateway ----
mkdir -p "$RUN/gw"
printf 'review-roles11-cluster-secret-0123456789abcdef\n' > "$RUN/cluster_secret"
nohup timeout 3600 "$BIN" --data-dir "$RUN/gw/lead" \
  --listen 127.0.0.1:22354 --auth scram --user esuyo \
  --password-file "$RUN/es_pw" --role leader \
  --repl-listen 127.0.0.1:22362 \
  --cluster-secret-file "$RUN/cluster_secret" \
  > "$RUN/gw/lead.log" 2>&1 &
echo $! > "$RUN/gw/lead.pid"
sleep 2
nohup timeout 3600 "$GW" --listen 127.0.0.1:22355 \
  --node 127.0.0.1:22354@127.0.0.1:22362 \
  --user esuyo --password-file "$RUN/es_pw" \
  --auth scram --backend-user esuyo \
  --backend-password-file "$RUN/es_pw" --backend-auth scram \
  --cluster-secret-file "$RUN/cluster_secret" \
  > "$RUN/gw/gw.log" 2>&1 &
echo $! > "$RUN/gw/gw.pid"
sleep 2
PYTHONPATH="$HOME/bench/pyclient" python3 - <<'PY' || true
import psycopg, time
def c(port,u="esuyo",pw="bootpw"):
    return psycopg.connect(f"host=127.0.0.1 port={port} user={u} dbname=esuyo password={pw} connect_timeout=4",autocommit=True)
for port in (22354,22355):
    for i in range(30):
        try:
            x=c(port); cur=x.cursor()
            for sql in ["CREATE ROLE gwro LOGIN PASSWORD 'Role10!Passw0rd1'",
                        "CREATE TABLE t10(id int primary key, secret text)",
                        "INSERT INTO t10 VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
                        "GRANT SELECT ON t10 TO gwro"]:
                try: cur.execute(sql)
                except Exception: pass
            x.close(); print("gw ready",port); break
        except Exception: time.sleep(0.3)
PY
echo "READY pg=$(cat $RUN/pg.pid) es=$(cat $RUN/es_scram.pid) trust=$(cat $RUN/es_trust.pid) lead=$(cat $RUN/gw/lead.pid) gw=$(cat $RUN/gw/gw.pid)"
