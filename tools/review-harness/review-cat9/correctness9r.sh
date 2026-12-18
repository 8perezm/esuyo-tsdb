#!/bin/bash
# reviewer cat9 correctness bundle on the laptop (own servers, ports 24060-24069).
set -u
D="$HOME/bench/cat9rev"
B="$D/bin/esuyo-branch"
PGBIN="$HOME/bench/pg18/usr/usr/lib/postgresql/18/bin"
mkdir -p "$D/logs"
echo "VERIFY_START $(date -u +%FT%TZ)"
python3 "$D/verify8r.py" "$B" "$PGBIN" 24064 24065 "$D/logs/verify9r" > "$D/logs/verify9r.console" 2>&1
echo "VERIFY_RC=$? $(date -u +%FT%TZ)"
grep -E "CATALOG|PARAM|SECURITY|CONSTRAINTS|VERIFY8R" "$D/logs/verify9r.console" | head -12
echo "TABLEOID_START $(date -u +%FT%TZ)"
python3 "$D/tableoid_diff9r.py" "$B" 24066 24067 "$D/logs/tableoid9r" > "$D/logs/tableoid9r.console" 2>&1
echo "TABLEOID_RC=$? $(date -u +%FT%TZ)"
grep -E "SHAPES|SEQ |SHAPE_DIFF|TABLEOID_DIFF" "$D/logs/tableoid9r.console" | head -30
echo "JDBC_START $(date -u +%FT%TZ)"
rm -rf /dev/shm/cat9rev-jdbc; "$B" --data-dir /dev/shm/cat9rev-jdbc --listen 127.0.0.1:24068 --auth trust --wal-sync none > "$D/logs/jdbc9r-server.log" 2>&1 &
JP=$!
sleep 3
cd "$D"
export PATH="$HOME/bench/tools/jdk21/bin:$PATH"
javac -cp "$HOME/bench/tools/postgresql-42.7.4.jar" Meta9r.java 2>&1
java -cp ".:$HOME/bench/tools/postgresql-42.7.4.jar" Meta9r 24068 esuyo > "$D/logs/jdbc9r.log" 2>&1
echo "JDBC_RC=$? errors=$(grep -c ERROR "$D/logs/jdbc9r.log")"
kill "$JP" 2>/dev/null; wait "$JP" 2>/dev/null; rm -rf /dev/shm/cat9rev-jdbc
echo "CORRECTNESS9R_DONE $(date -u +%FT%TZ)"
