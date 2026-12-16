#!/usr/bin/env python3
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lib2 import Engine

e = Engine("probe_subq", fresh=True)
try:
    c = e.c
    c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    c.execute("INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',5),('2026-12-11 11:05:00','BBB',7)")
    c.execute("CREATE MATERIALIZED VIEW mv AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
    c.execute("REFRESH MATERIALIZED VIEW mv")
    e.restart(); c = e.c
    for sql in ["SELECT * FROM mv",
                "SELECT * FROM (SELECT sym, SUM(qty) AS s FROM t GROUP BY sym) z",
                "SELECT sym, SUM(qty) AS s FROM t GROUP BY sym"]:
        try:
            print("OK", sql[:50], c.execute(sql).fetchall(), flush=True)
        except Exception as ex:
            print("ERR", sql[:50], str(ex)[:120], flush=True)
finally:
    e.stop()
