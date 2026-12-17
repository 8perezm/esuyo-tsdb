#!/bin/bash
# Adapted R8 repro setup (roles8): ES SCRAM 21852 + trust 21853.
# PG oracle (21851) is started separately (already running).
set -u
ROOT="$HOME/bench/wt-fix-roles7-srv"
BIN="$ROOT/target/release/esuyo-server"
mkdir -p "$ROOT/run8"
printf 'bootpw\n' > "$ROOT/run8/es_pw"
if ! pgrep -f "esuyo-server --data-dir $ROOT/run8/es_scram" >/dev/null 2>&1; then
  nohup timeout 5400 "$BIN" --data-dir "$ROOT/run8/es_scram" --listen 127.0.0.1:21852 \
     --auth scram --user esuyo --password-file "$ROOT/run8/es_pw" \
     --repl-listen off >"$ROOT/run8/es_scram.log" 2>&1 &
  echo "es_scram pid=$!"
fi
if ! pgrep -f "esuyo-server --data-dir $ROOT/run8/es_trust" >/dev/null 2>&1; then
  nohup timeout 5400 "$BIN" --data-dir "$ROOT/run8/es_trust" --listen 127.0.0.1:21853 \
     --auth trust --user esuyo --repl-listen off >"$ROOT/run8/es_trust.log" 2>&1 &
  echo "es_trust pid=$!"
fi
sleep 2
echo READY
