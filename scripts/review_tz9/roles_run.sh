#!/bin/bash
# Roles x TZ re-check on the FINAL tree (dev-02), remapped to port 23164.
set -u
BIN=$HOME/bench/wt-review-tz8-srv/target/debug/esuyo-server
RUN=$HOME/bench/wt-review-tz8-srv/tz8roles
PORT=23164
mkdir -p "$RUN"
printf 'bootpw\n' > "$RUN/pw"
rm -rf "$RUN/data"
nohup timeout 600 "$BIN" --data-dir "$RUN/data" --listen 127.0.0.1:$PORT \
  --auth scram --user esuyo --password-file "$RUN/pw" --repl-listen off \
  >"$RUN/server.log" 2>&1 &
PID=$!
echo "ROLES_SERVER_PID=$PID"
for i in $(seq 1 100); do
  python3 - <<PY 2>/dev/null && break
import psycopg, sys
sys.path.insert(0, "$HOME/bench/pyclient")
psycopg.connect("host=127.0.0.1 port=$PORT user=esuyo dbname=esuyo password=bootpw connect_timeout=1").close()
PY
  sleep 0.2
done
cd "$HOME/bench/wt-review-tz8-srv"
ES_PORT=$PORT PYTHONPATH=$HOME/bench/pyclient timeout 300 python3 tz8_roles_tz.py > "$RUN/roles_result.log" 2>&1
echo "ROLES_RC=$?"
tail -6 "$RUN/roles_result.log"
kill $PID 2>/dev/null || true
echo "ROLES_SERVER_STOPPED"
