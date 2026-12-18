#!/bin/bash
# catalog9 JDBC probes against esuyo-fixed (laptop). Usage: cat9_jdbc_probes.sh <binary> <tag>
set -u
BIN="${1:-$HOME/bench/catalog9/bin/esuyo-fixed}"
TAG="${2:-fixed}"
PORT=23371
DATA="/dev/shm/cat9-jdbc-$TAG"
python3 -c "import shutil,sys; shutil.rmtree(sys.argv[1], ignore_errors=True)" "$DATA"
"$BIN" --data-dir "$DATA" --listen "127.0.0.1:$PORT" --auth trust --wal-sync none > "$HOME/bench/catalog9/logs/jdbc-$TAG-server.log" 2>&1 &
SRV=$!
cleanup() { kill $SRV 2>/dev/null; wait $SRV 2>/dev/null; python3 -c "import shutil,sys; shutil.rmtree(sys.argv[1], ignore_errors=True)" "$DATA"; }
trap cleanup EXIT
sleep 3
cd "$HOME/bench/catalog8" || exit 1
CP=".:$HOME/bench/tools/postgresql-42.7.4.jar"
echo "=== TZ9JdbcProbe ==="
timeout 300 java -cp "$CP" TZ9JdbcProbe $PORT esuyo
echo "=== TZ9JdbcNpe ==="
timeout 300 java -cp "$CP" TZ9JdbcNpe $PORT esuyo
echo "=== Cat8IndexInfo ==="
timeout 300 java -cp "$CP" Cat8IndexInfo $PORT esuyo
echo "=== Cat8ParamMeta ==="
timeout 300 java -cp "$CP" Cat8ParamMeta $PORT esuyo
echo "JDBC PROBES DONE tag=$TAG $(date -u)"
