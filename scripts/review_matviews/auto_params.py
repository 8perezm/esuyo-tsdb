#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
import psycopg
s = Server("autoparams")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, "ALTER TABLE t DROP COLUMN qty")
    time.sleep(1.2)
    def warns(): return s.log.read_text(errors="replace").count("AUTO_REFRESH of materialized view")
    def show(tag, ok, r):
        print(f"{tag}: ok={ok} warns={warns()} err={str(r)[:80] if not ok else ''}", flush=True)
    # fresh connection, prepare_threshold=None, plain select amv
    c1 = psycopg.connect(s.dsn(), autocommit=True, prepare_threshold=None)
    show("fresh noprep SELECT * FROM amv", *try_sql(c1, "SELECT * FROM amv"))
    time.sleep(0.1)
    show("fresh noprep SELECT 1", *try_sql(c1, "SELECT 1"))
    # fresh connection default, SELECT 1 once then read amv
    c2 = psycopg.connect(s.dsn(), autocommit=True)
    show("default SELECT 1 #1", *try_sql(c2, "SELECT 1"))
    show("default SELECT * FROM amv", *try_sql(c2, "SELECT * FROM amv"))
    # fresh connection parameterized query
    c3 = psycopg.connect(s.dsn(), autocommit=True)
    show("param SELECT %s", *try_sql(c3, "SELECT %s", (1,)))
    time.sleep(0.1)
    # fresh connection prepared threshold none param
    c4 = psycopg.connect(s.dsn(), autocommit=True, prepare_threshold=None)
    show("noprep param SELECT %s", *try_sql(c4, "SELECT %s", (1,)))
    # fresh connection simple SELECT 1 x6 default to confirm prepared bypass
    c5 = psycopg.connect(s.dsn(), autocommit=True)
    for i in range(7):
        ok, r = try_sql(c5, "SELECT 1")
        print(f"default SELECT 1 #{i}: warns={warns()}", flush=True)
finally:
    s.stop()
