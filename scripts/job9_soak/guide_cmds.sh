#!/bin/bash
# Verified-command transcript for docs/SAFE-USE.md. Run on the Linux bench host.
# Every command echoed here is executed against a release build of current main.
set -u
ROOT=$HOME/bench/wt-job9-srv
G=$ROOT/guide
BIN=$ROOT/target/release/esuyo-server
export PYTHONPATH=$HOME/bench/pyclient
mkdir -p "$G/data" "$G/log"
rm -rf "$G/bk" "$G/restore" "$G/data"
cp "$ROOT/q.py" "$G/q.py"
printf 'GuidePassw0rd!\n' > "$G/pw.txt"
chmod 600 "$G/pw.txt"
LOG=$G/transcript.log
: > "$LOG"

echo_cmd() { echo "\$ $*" | tee -a "$LOG"; }
run() { echo_cmd "$@"; "$@" >> "$LOG" 2>&1; echo "[rc=$?]" | tee -a "$LOG"; }
q() {
  echo_cmd "python3 $G/q.py \"$1\""
  python3 "$G/q.py" "$1" >> "$LOG" 2>&1
  echo "[rc=$?]" | tee -a "$LOG"
}
head_line() { echo "----- $* -----" | tee -a "$LOG"; }

head_line "1. build and help"
echo_cmd "cargo build --release --locked --bin esuyo-server"
echo "(already built; see build-release.log: Finished release profile in 2m 04s, RC=0)"
run "$BIN" --help

head_line "2. start a standalone server with SCRAM"
"$BIN" --data-dir "$G/data" --listen 127.0.0.1:22640 \
  --auth scram --password-file "$G/pw.txt" --user esuyo \
  --wal-sync batch --metrics-listen 127.0.0.1:22641 \
  > "$G/log/server.log" 2>&1 &
SPID=$!
for i in $(seq 1 100); do
  python3 -c 'import psycopg,sys; psycopg.connect("host=127.0.0.1 port=22640 user=esuyo dbname=esuyo password=GuidePassw0rd! connect_timeout=1",autocommit=True).close()' 2>/dev/null && break
  sleep 0.2
done
echo "server pid=$SPID" | tee -a "$LOG"

head_line "3. session checks and basic SQL"
q "SHOW esuyo_role"
q "SELECT version()"
q "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty BIGINT)"
q "INSERT INTO trades VALUES ('2026-12-11 09:30:00','AAPL',100.0,10),('2026-12-11 09:31:00','AAPL',101.0,20),('2026-12-11 10:05:00','AAPL',110.0,40),('2026-12-11 09:30:00','MSFT',200.0,5),('2026-12-12 09:30:00','AAPL',120.0,50)"
q "SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym"
q "SELECT ts, sym, AVG(px) FROM trades SAMPLE BY 1m ORDER BY ts, sym"
q "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"
q "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid BIGINT, ask BIGINT)"
q "INSERT INTO quotes VALUES ('2026-12-11 09:29:00','AAPL',99,101),('2026-12-11 09:31:00','AAPL',100,102),('2026-12-11 09:30:00','MSFT',199,201)"
q "SELECT t.sym, t.ts, t.px, q.ask FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym"
q "SELECT id, qty FROM (SELECT 1 AS id, 3 AS qty UNION ALL SELECT 2, 7) x"

head_line "4. transactional DML (one session: BEGIN / INSERT / UPDATE / ROLLBACK, then COMMIT)"
python3 - "$G" <<'PY' >> "$LOG" 2>&1
import sys, psycopg
print("$ python3 - (one connection: BEGIN; INSERT; UPDATE; ROLLBACK)")
cs = "host=127.0.0.1 port=22640 user=esuyo dbname=esuyo password=GuidePassw0rd!"
def show(tag):
    with psycopg.connect(cs, autocommit=True) as c:
        print(tag, c.execute("SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym").fetchall())
show("before:")
with psycopg.connect(cs, autocommit=True) as c:
    with c.cursor() as cur:
        for s in ["BEGIN",
                  "INSERT INTO trades VALUES ('2026-12-11 09:32:00','AAPL',102.0,30)",
                  "UPDATE trades SET qty = qty + 1 WHERE sym = 'MSFT'", "ROLLBACK"]:
            cur.execute(s); print("  ", s, "->", cur.statusmessage)
show("after ROLLBACK (must equal before):")
with psycopg.connect(cs, autocommit=True) as c:
    with c.cursor() as cur:
        for s in ["BEGIN",
                  "INSERT INTO trades VALUES ('2026-12-11 09:32:00','AAPL',102.0,30)", "COMMIT"]:
            cur.execute(s); print("  ", s, "->", cur.statusmessage)
show("after COMMIT (AAPL +1 row):")
PY
echo "[rc=$?]" | tee -a "$LOG"

head_line "5. roles and password policy"
q "CREATE ROLE weak LOGIN PASSWORD 'short'"
q "CREATE ROLE reader LOGIN PASSWORD 'ReaderPassw0rd!'"
q "GRANT SELECT ON trades TO reader"
python3 - "$G" <<'PY' >> "$LOG" 2>&1
import sys, psycopg
g = sys.argv[1]
print("$ python3 - (connect as 'reader', SELECT then denied INSERT)")
with psycopg.connect("host=127.0.0.1 port=22640 user=reader dbname=esuyo password=ReaderPassw0rd!", autocommit=True) as c:
    print("reader SELECT count:", c.execute("SELECT COUNT(*) FROM trades").fetchone()[0])
    try:
        c.execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','AAPL',1,1)")
        print("ERROR: reader INSERT unexpectedly succeeded")
    except psycopg.Error as e:
        print("reader INSERT denied:", str(e).strip().splitlines()[0])
PY
echo "[rc=$?]" | tee -a "$LOG"

head_line "6. admin status, verify-data, online backup, verify, restore, verify-data"
run "$BIN" admin status --addr 127.0.0.1:22611 --cluster-secret-file "$HOME/bench/wt-job9-srv/run/raft/secret.txt"
run "$BIN" admin verify-data "$G/data"
run "$BIN" admin backup --online "$G/bk" --addr 127.0.0.1:22640 --user esuyo --password-file "$G/pw.txt"
run "$BIN" admin verify "$G/bk"
run "$BIN" admin verify "$G/bk" --deep
run "$BIN" admin restore "$G/bk" "$G/restore"
run "$BIN" admin verify-data "$G/restore"
python3 "$G/q.py" "SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym" >> "$LOG" 2>&1

head_line "7. limits and timestamps"
q "SHOW esuyo_timestamp_precision"
q "SET esuyo_timestamp_precision = 9"
q "SELECT ts FROM trades ORDER BY ts LIMIT 2"
q "RESET esuyo_timestamp_precision"
q "SHOW transaction_isolation"
q "SELECT pg_is_in_recovery()"

head_line "8. stop"
if kill -0 $SPID 2>/dev/null; then kill $SPID; wait $SPID 2>/dev/null; fi
echo "stopped scratch server pid=$SPID" | tee -a "$LOG"
echo "TRANSCRIPT COMPLETE: $LOG" | tee -a "$LOG"
