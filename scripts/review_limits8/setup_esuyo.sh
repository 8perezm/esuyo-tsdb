#!/bin/bash
set -u
B=$HOME/bench
pgrep -f 'lb8-fixed-server|lb8-main-server' | while read p; do kill "$p" 2>/dev/null || true; done
sleep 2
printf 'client-check-secret\n' > "$B/lb8-secret.txt"
nohup timeout 5400 "$B/lb8-fixed-server" --data-dir "$B/lb8-r2-data" \
  --listen 127.0.0.1:21700 --auth trust --role leader \
  --cluster-secret-file "$B/lb8-secret.txt" --node-id r2 --repl-listen off \
  > "$B/lb8-logs/r2.log" 2>&1 < /dev/null & echo "r2=$!"
nohup timeout 5400 "$B/lb8-main-server" --data-dir "$B/lb8-main-data" \
  --listen 127.0.0.1:21701 --auth trust --role leader \
  --cluster-secret-file "$B/lb8-secret.txt" --node-id mn --repl-listen off \
  > "$B/lb8-logs/main.log" 2>&1 < /dev/null & echo "main=$!"
sleep 4
for p in 21700 21701; do
  python3 - "$p" <<'PY' 2>&1 || tail -6 "$B/lb8-logs/r2.log"
import sys, psycopg
psycopg.connect(f"host=127.0.0.1 port={sys.argv[1]} dbname=esuyo user=esuyo connect_timeout=2", autocommit=True).close()
print("port", sys.argv[1], "OK")
PY
done
