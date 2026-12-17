#!/bin/bash
ROOT="$HOME/bench/wt-review-roles7-srv"
BIN="$ROOT/target/release/esuyo-server"
D="$ROOT/run8/rf"
rm -rf "$D" 2>/dev/null || true
mkdir -p "$D"
timeout 30 "$BIN" --data-dir "$D" --listen 127.0.0.1:22019 --auth trust --user esuyo >"$D/srv.log" 2>&1 &
SP=$!
sleep 2
psql -h 127.0.0.1 -p 22019 -U esuyo -d esuyo -c "CREATE ROLE rf1 LOGIN PASSWORD 'Role7!Passw0rd1'" 2>&1 | head -5
sleep 1
ls -la "$D" | grep -i roles || echo "NO ROLES FILE"
kill $SP 2>/dev/null; wait $SP 2>/dev/null
