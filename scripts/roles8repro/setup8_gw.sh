#!/bin/bash
# Adapted R8 repro gateway setup (roles8): leader pg 21856 / repl 21857,
# gateway 21858.
set -u
ROOT="$HOME/bench/wt-fix-roles7-srv"
BIN="$ROOT/target/release/esuyo-server"
GW="$ROOT/target/release/esuyo-gateway"
mkdir -p "$ROOT/run8/gw"
printf 'bootpw\n' > "$ROOT/run8/es_pw"
printf 'a-secret-for-review-roles8-0123456789abcdef\n' > "$ROOT/run8/cluster_secret"

if ! pgrep -f "esuyo-server --data-dir $ROOT/run8/gw/lead" >/dev/null 2>&1; then
  nohup timeout 5400 "$BIN" --data-dir "$ROOT/run8/gw/lead" \
    --listen 127.0.0.1:21856 --auth scram --user esuyo \
    --password-file "$ROOT/run8/es_pw" \
    --role leader --repl-listen 127.0.0.1:21857 \
    --cluster-secret-file "$ROOT/run8/cluster_secret" \
    > "$ROOT/run8/gw/lead.log" 2>&1 &
  echo "leader pid=$!"
fi
sleep 2
if ! pgrep -f "esuyo-gateway --listen 127.0.0.1:21858" >/dev/null 2>&1; then
  nohup timeout 5400 "$GW" --listen 127.0.0.1:21858 \
    --node 127.0.0.1:21856@127.0.0.1:21857 \
    --user esuyo --password-file "$ROOT/run8/es_pw" \
    --auth scram --backend-user esuyo \
    --backend-password-file "$ROOT/run8/es_pw" --backend-auth scram \
    --cluster-secret-file "$ROOT/run8/cluster_secret" \
    > "$ROOT/run8/gw/gw.log" 2>&1 &
  echo "gateway pid=$!"
fi
sleep 2
echo READY
