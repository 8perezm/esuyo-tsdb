#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
s = Server("autodiag2", extra_args=["--log-queries"])
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW a1 WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, f"CREATE MATERIALIZED VIEW a2 WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, "ALTER TABLE t DROP COLUMN qty")
    time.sleep(1.2)
    def warns(): return s.log.read_text(errors="replace").count("AUTO_REFRESH of materialized view")
    for i in range(8):
        ok, r = try_sql(c, "SELECT 1")
        print(f"select {i} warns={warns()}", flush=True)
        time.sleep(0.15)
    print("read a1:", try_sql(c, "SELECT * FROM a1"), "warns=", warns(), flush=True)
    print("read a2:", try_sql(c, "SELECT * FROM a2"), "warns=", warns(), flush=True)
    time.sleep(2.0)
    print("after 2s select:", try_sql(c, "SELECT 1"), "warns=", warns(), flush=True)
    # recreate view after drop
    q(c, "DROP MATERIALIZED VIEW a1")
    q(c, "DROP MATERIALIZED VIEW a2")
    q(c, "ALTER TABLE t ADD COLUMN qty LONG")
    q(c, f"CREATE MATERIALIZED VIEW b1 WITH (AUTO_REFRESH = '1s') AS {Q}")
    time.sleep(1.2)
    q(c, "INSERT INTO t VALUES ('2026-12-11 11:00:00','BBB',7)")
    print("b1 read after:", try_sql(c, "SELECT * FROM b1"), "warns=", warns(), flush=True)
    print("log tail:", s.tail_log(15), flush=True)
finally:
    s.stop()
