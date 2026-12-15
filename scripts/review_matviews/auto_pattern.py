#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
s = Server("autopat")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, "ALTER TABLE t DROP COLUMN qty")
    time.sleep(1.2)
    def warns(): return s.log.read_text(errors="replace").count("AUTO_REFRESH of materialized view")
    t0 = time.time()
    for i in range(25):
        ok, r = try_sql(c, "SELECT 1")
        print(f"t={time.time()-t0:.2f} select {i} warns={warns()}", flush=True)
        time.sleep(0.2)
finally:
    s.stop()
