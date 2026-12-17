#!/bin/bash
set -u
B=$HOME/bench
mkdir -p "$B/lb-main-data"
if ! pgrep -f 'lb-main-server.*21301' >/dev/null; then
  nohup timeout 5400 "$B/lb-main-server" --data-dir "$B/lb-main-data" \
    --listen 127.0.0.1:21301 --auth trust --role leader \
    --repl-listen 127.0.0.1:21341 \
    --cluster-secret-file "$B/lb-secret.txt" --node-id review-main \
    > "$B/lb-logs/main.log" 2>&1 < /dev/null &
  echo "main pid=$!"
fi
sleep 3
tail -3 "$B/lb-logs/main.log"
export PYTHONPATH="$B/pyclient"
timeout 300 python3 "$B/set_matrix.py" 'host=127.0.0.1 port=21301 dbname=esuyo user=esuyo' "$B/lb-set-main.jsonl" main
python3 - <<'PY'
import json
fx={(r['name'],r['form']):r for r in map(json.loads,open('/home/miguel/bench/lb-set-fixed.jsonl'))}
mn={(r['name'],r['form']):r for r in map(json.loads,open('/home/miguel/bench/lb-set-main.jsonl'))}
print('=== NEW 42704 refusals in fixed (main accepted) ===')
for k,f in fx.items():
    m=mn.get(k)
    if m and m['ok'] and not f['ok'] and f['sqlstate']=='42704':
        print(' ',k, f['msg'][:80])
print('=== refusals present on main too (pre-existing scope) ===')
n=0
for k,f in fx.items():
    m=mn.get(k)
    if m and not f['ok'] and not m['ok']:
        n+=1
print('  count',n)
PY
