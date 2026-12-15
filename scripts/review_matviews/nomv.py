#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
s = Server("nomvchk")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    for name, sql in [
        ("e1", "CREATE MATERIALIZED VIEW e1 AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h WITH NO DATA"),
        ("e2", "CREATE MATERIALIZED VIEW e2 AS SELECT * FROM t WITH NO DATA"),
        ("e3", "CREATE MATERIALIZED VIEW e3 AS SELECT ts, SUM(qty) FROM t GROUP BY ts WITH NO DATA"),
        ("e4", "CREATE MATERIALIZED VIEW e4 AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"),
    ]:
        print(name, "create:", try_sql(c, sql), flush=True)
        print(name, "select:", try_sql(c, f"SELECT * FROM {name}"), flush=True)
    print("pg_matviews:", try_sql(c, "SELECT matviewname, ispopulated, definition FROM pg_matviews ORDER BY 1"), flush=True)
finally:
    s.stop()
