#!/bin/bash
ROOT="$HOME/bench/wt-review-roles7-srv"
old=$(pgrep -f "esuyo-gateway --listen 127.0.0.1:22016" | head -1)
[ -n "$old" ] && kill "$old" && sleep 1
export ESUYO_AUTH_THROTTLE=off
nohup timeout 3600 "$ROOT/target/release/esuyo-gateway" \
  --listen 127.0.0.1:22016 --node 127.0.0.1:22014@127.0.0.1:22015 \
  --user esuyo --password-file "$ROOT/run8/es_pw" --auth scram \
  --backend-user esuyo --backend-password-file "$ROOT/run8/es_pw" \
  --backend-auth scram --cluster-secret-file "$ROOT/run8/cluster_secret" \
  > "$ROOT/run8/gw/gw2.log" 2>&1 &
echo "GW2 pid=$!"
sleep 2
