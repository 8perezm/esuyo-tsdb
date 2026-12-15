#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
import psycopg
s = Server("autoshapes")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, "ALTER TABLE t DROP COLUMN qty")
    time.sleep(1.2)
    def warns(): return s.log.read_text(errors="replace").count("AUTO_REFRESH of materialized view")
    tests = [
        ("SELECT * FROM amv", None),
        ("SELECT * FROM amv ORDER BY 1", None),
        ("SELECT ts FROM amv", None),
        ("SELECT COUNT(*) FROM amv", None),
        ("SELECT * FROM amv WHERE sym='AAA'", None),
        ("SELECT %s", (1,)),
    ]
    for sql, params in tests:
        cnew = psycopg.connect(s.dsn(), autocommit=True, prepare_threshold=None)
        before = warns()
        ok, r = try_sql(cnew, sql, params)
        time.sleep(0.15)
        after = warns()
        print(f"{sql!r}: tok={ok} delta_warn={after-before} warns={after} err={str(r)[:60] if not ok else ''}", flush=True)
        cnew.close()
finally:
    s.stop()
