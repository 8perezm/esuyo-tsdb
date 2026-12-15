#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
s = Server("restchk")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    print("create:", try_sql(c, f"CREATE MATERIALIZED VIEW mv AS {Q}"), flush=True)
    print("select before restart:", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
    print(".matviews files:", [(p.name, p.read_text()[:200]) for p in (s.dir/".matviews").glob("*")] if (s.dir/".matviews").exists() else None, flush=True)
    c = s.restart()
    for i in range(3):
        print("select after standalone restart", i, try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
    print("pg_class:", try_sql(c, "SELECT relname, relkind FROM pg_class WHERE relname LIKE '\''%mv%'\''"), flush=True)
    print("refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
    print("select after refresh:", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
    # also refresh then restart
    print("restart2...", flush=True)
    c = s.restart()
    print("select after restart2:", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
finally:
    s.stop()
