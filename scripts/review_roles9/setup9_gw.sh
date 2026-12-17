#!/bin/bash
# Review-roles9 gateway test rig: leader 22106 / repl 22107 / gateway 22108.
set -u
ROOT="$HOME/bench/wt-review-roles8-srv"
BIN="$ROOT/target/release/esuyo-server"
GW="$ROOT/target/release/esuyo-gateway"
mkdir -p "$ROOT/run9/gw"
printf 'bootpw\n' > "$ROOT/run9/es_pw"
printf 'a-secret-for-review-roles9-0123456789abcdef\n' > "$ROOT/run9/cluster_secret"

if ! pgrep -f "esuyo-server --data-dir $ROOT/run9/gw/lead" >/dev/null 2>&1; then
  nohup timeout 3600 "$BIN" --data-dir "$ROOT/run9/gw/lead" \
    --listen 127.0.0.1:22106 --auth scram --user esuyo \
    --password-file "$ROOT/run9/es_pw" \
    --role leader --repl-listen 127.0.0.1:22107 \
    --cluster-secret-file "$ROOT/run9/cluster_secret" \
    > "$ROOT/run9/gw/lead.log" 2>&1 &
  echo "leader pid=$!"
fi
sleep 3
if ! pgrep -f "esuyo-gateway --listen 127.0.0.1:22108" >/dev/null 2>&1; then
  nohup timeout 3600 "$GW" --listen 127.0.0.1:22108 \
    --node 127.0.0.1:22106@127.0.0.1:22107 \
    --user esuyo --password-file "$ROOT/run9/es_pw" \
    --auth scram --backend-user esuyo \
    --backend-password-file "$ROOT/run9/es_pw" --backend-auth scram \
    --cluster-secret-file "$ROOT/run9/cluster_secret" \
    > "$ROOT/run9/gw/gw.log" 2>&1 &
  echo "gateway pid=$!"
fi
sleep 3
echo GW_READY9
