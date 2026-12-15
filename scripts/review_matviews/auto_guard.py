#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
s = Server("autoguard")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, "ALTER TABLE t DROP COLUMN qty")
    time.sleep(1.2)
    def warns(): return s.log.read_text(errors="replace").count("AUTO_REFRESH of materialized view")
    for i in range(10):
        ok, r = try_sql(c, "SELECT 1")
        print(f"select {i} ok={ok} warns={warns()}", flush=True)
        time.sleep(0.25)
    # Fix source and see if auto-refresh recovers after failures
    q(c, "ALTER TABLE t ADD COLUMN qty LONG")
    q(c, "INSERT INTO t VALUES ('2026-12-11 11:15:00','BBB',9)")
    time.sleep(1.3)
    print("before recovery select mv:", try_sql(c, "SELECT * FROM amv ORDER BY 1,2"), flush=True)
    print("warns after read:", warns(), flush=True)
    # SELECT 1 to trigger
    for i in range(5):
        try_sql(c, "SELECT 1")
    time.sleep(0.2)
    print("after SELECT1 mv:", try_sql(c, "SELECT * FROM amv ORDER BY 1,2"), flush=True)
    print("warns end:", warns(), flush=True)
    # new due view with same engine (drop invalid view? create second auto view due)
    q(c, "CREATE MATERIALIZED VIEW amv2 WITH (AUTO_REFRESH = '1s') AS " + Q)
    time.sleep(0.2)
    q(c, "INSERT INTO t VALUES ('2026-12-11 12:15:00','CCC',11)")
    time.sleep(1.3)
    # first statement triggers refresh of due amv (if okay) and amv2
    print("select1:", try_sql(c, "SELECT 1"), flush=True)
    print("amv2 after:", try_sql(c, "SELECT * FROM amv2 ORDER BY 1,2"), flush=True)
    print("log tail:", s.tail_log(12), flush=True)
finally:
    s.stop()
