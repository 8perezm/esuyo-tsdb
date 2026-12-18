#!/bin/bash
# Gateway + leader for round-10 probes.  Ports 22254 (leader pg), 22262 (repl),
# 22255 (gateway). Run on the server.
set -u
ROOT="$HOME/bench/wt-review-roles9-srv"
BIN="$ROOT/target/release/esuyo-server"
GW="$ROOT/target/release/esuyo-gateway"
RUN="$ROOT/run10/gw"
mkdir -p "$RUN"
printf 'bootpw\n' > "$ROOT/run10/es_pw"
printf 'review-roles10-cluster-secret-0123456789abcdef\n' > "$ROOT/run10/cluster_secret"
for p in 22254 22262 22255; do fuser -k ${p}/tcp >/dev/null 2>&1 || true; done
sleep 1
rm -rf "$RUN/lead"
nohup timeout 3600 "$BIN" --data-dir "$RUN/lead" \
  --listen 127.0.0.1:22254 --auth scram --user esuyo \
  --password-file "$ROOT/run10/es_pw" --role leader \
  --repl-listen 127.0.0.1:22262 \
  --cluster-secret-file "$ROOT/run10/cluster_secret" \
  > "$RUN/lead.log" 2>&1 &
echo $! > "$RUN/lead.pid"
sleep 2
nohup timeout 3600 "$GW" --listen 127.0.0.1:22255 \
  --node 127.0.0.1:22254@127.0.0.1:22262 \
  --user esuyo --password-file "$ROOT/run10/es_pw" \
  --auth scram --backend-user esuyo \
  --backend-password-file "$ROOT/run10/es_pw" --backend-auth scram \
  --cluster-secret-file "$ROOT/run10/cluster_secret" \
  > "$RUN/gw.log" 2>&1 &
echo $! > "$RUN/gw.pid"
sleep 2
echo "READY lead=$(cat $RUN/lead.pid) gw=$(cat $RUN/gw.pid)"
