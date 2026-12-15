#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted
import psycopg
s = Server("txsimple")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    c2 = psycopg.connect(s.dsn(), autocommit=False)
    cur = c2.cursor(); cur.execute("BEGIN"); cur.execute("INSERT INTO t VALUES ('2026-12-11 10:45:00','AAA',9)")
    c2.rollback(); c2.close()
    print("after plain INSERT rollback:", rows_sorted(c, "SELECT ts, qty FROM t ORDER BY ts"), flush=True)
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
    c3 = psycopg.connect(s.dsn(), autocommit=False)
    cur = c3.cursor(); cur.execute("BEGIN"); cur.execute("INSERT INTO t VALUES ('2026-12-11 11:05:00','BBB',7)"); cur.execute("REFRESH MATERIALIZED VIEW mv")
    print("in-tx base visible:", rows_sorted(c3, "SELECT ts, qty FROM t ORDER BY ts"), flush=True)
    c3.rollback(); c3.close()
    print("after INSERT+REFRESH rollback base:", rows_sorted(c, "SELECT ts, qty FROM t ORDER BY ts"), flush=True)
    print("after INSERT+REFRESH rollback mv:", rows_sorted(c, "SELECT * FROM mv"), flush=True)
finally:
    s.stop()
