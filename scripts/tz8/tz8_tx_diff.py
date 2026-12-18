#!/usr/bin/env python3
"""tz8 TRANSACTIONS: identical tz statement sequences on esuyo and
PostgreSQL 18.7 (explicit transactions, SET LOCAL TimeZone, timestamptz
INSERT/UPDATE/DELETE inside a block, ROLLBACK restores TimeZone).
Env: ES_PORT (22942), PG_PORT (22943), PG_USER (miguel), PW_BOOT.
Prints N= comparisons; exit 1 on any mismatch.
Fault-injection self-check: TZ8_INJECT_FAULT=1 flips one expected value
and the harness MUST then report a mismatch (negative control).
"""
import os, sys
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

ESP = int(os.environ.get("ES_PORT", "22942"))
PGP = int(os.environ.get("PG_PORT", "22943"))
PGU = os.environ.get("PG_USER", "miguel")
BOOT = os.environ.get("PW_BOOT", "bootpw")
INJECT = os.environ.get("TZ8_INJECT_FAULT") == "1"

es = psycopg.connect(f"host=127.0.0.1 port={ESP} user=esuyo dbname=esuyo password={BOOT}")
pg = psycopg.connect(f"host=127.0.0.1 port={PGP} user={PGU} dbname=postgres")
es.autocommit = False; pg.autocommit = False
ec, pc = es.cursor(), pg.cursor()
N = 0; MIS = []

def _norm(x):
    if isinstance(x, bytes):
        x = x.decode()
    return str(x)

def run(cur, sql):
    try:
        cur.execute(sql)
        if cur.description:
            return ("ok", [tuple(_norm(x) for x in r) for r in cur.fetchall()])
        return ("ok", [])
    except Exception as e:
        return ("err", (getattr(e, "sqlstate", None) or "?"))

def both(label, sql):
    global N
    N += 1
    a, b = run(ec, sql), run(pc, sql)
    # compare ok/err class and rows (error detail text differs freely)
    av = a[1] if a[0] == "ok" else "ERR"
    bv = b[1] if b[0] == "ok" else "ERR"
    if INJECT and label == "show_after_set_local":
        bv = [("INJECTED-FAULT",)]
    if av != bv:
        MIS.append((label, sql, a, b))
        print(f"MISMATCH {label} :: {sql} :: ES={a} PG={b}", flush=True)
    else:
        print(f"match {label} N={N} :: {sql[:80]}", flush=True)

def setup():
    for cur in (ec, pc):
        for sql in ["DROP TABLE IF EXISTS tztx",
                    "CREATE TABLE tztx(id int primary key, ts timestamptz, v int)",
                    "INSERT INTO tztx VALUES (1, TIMESTAMPTZ '2024-06-15 12:00:00+00', 10)"]:
            run(cur, sql)
    es.commit(); pg.commit()

def main():
    setup()
    both("set_tz_utc", "SET TIME ZONE 'UTC'")
    both("show0", "SHOW TIME ZONE")
    es.commit(); pg.commit()
    # SET LOCAL inside tx, then ROLLBACK must restore UTC
    both("begin1", "BEGIN")
    both("setlocal_ny", "SET LOCAL TIME ZONE 'America/New_York'")
    both("show_local_ny", "SHOW TIME ZONE")
    both("insert_tx", "INSERT INTO tztx VALUES (2, TIMESTAMPTZ '2024-11-03 06:30:00+00', 20)")
    both("update_tx", "UPDATE tztx SET v = 99 WHERE id = 1")
    both("delete_tx", "DELETE FROM tztx WHERE id = 2")
    both("rows_in_tx", "SELECT id, v, (ts AT TIME ZONE 'America/New_York')::text FROM tztx ORDER BY id")
    both("rollback1", "ROLLBACK")
    both("show_after_set_local", "SHOW TIME ZONE")
    both("rows_after_rollback", "SELECT id, v FROM tztx ORDER BY id")
    es.commit(); pg.commit()
    # COMMIT path: SET LOCAL + timestamptz insert persists
    both("begin2", "BEGIN")
    both("setlocal_kolkata", "SET LOCAL TIME ZONE 'Asia/Kolkata'")
    both("insert2", "INSERT INTO tztx VALUES (3, TIMESTAMP '2024-06-15 12:00:00', 30)")
    both("commit2", "COMMIT")
    both("show_after_commit", "SHOW TIME ZONE")
    both("rows_committed", "SELECT id, (ts AT TIME ZONE 'UTC')::text FROM tztx ORDER BY id")
    es.commit(); pg.commit()
    # plain SET inside tx + rollback of DML
    both("begin3", "BEGIN")
    both("set_plain_london", "SET TIME ZONE 'Europe/London'")
    both("delete_all", "DELETE FROM tztx")
    both("rollback3", "ROLLBACK")
    both("show_after_plain_rollback", "SHOW TIME ZONE")
    both("rows_restored", "SELECT count(*)::text FROM tztx")
    es.commit(); pg.commit()
    both("reset_tz", "RESET TIME ZONE")
    print(f"TOTAL={N} MISMATCHES={len(MIS)} INJECT={INJECT}")
    es.close(); pg.close()
    return 1 if MIS else 0

if __name__ == "__main__":
    sys.exit(main())
