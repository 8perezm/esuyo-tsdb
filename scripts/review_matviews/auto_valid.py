#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
import psycopg
s = Server("autovalid")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:45:00','BBB',7)")
    time.sleep(1.2)
    print("before trigger select * amv:", try_sql(c, "SELECT * FROM amv ORDER BY 1,2"), flush=True)
    print("after select * amv, log auto lines:", s.log.read_text(errors='replace').count("AUTO_REFRESH"), flush=True)
    print("select count(*):", try_sql(c, "SELECT COUNT(*) FROM amv"), "log auto:", s.log.read_text(errors='replace').count("AUTO_REFRESH"), flush=True)
    print("select 1:", try_sql(c, "SELECT 1"), "log auto:", s.log.read_text(errors='replace').count("AUTO_REFRESH"), flush=True)
    print("amv after select 1:", try_sql(c, "SELECT * FROM amv ORDER BY 1,2"), flush=True)
    # now add another row and wait; use parameterized SELECT to trigger?
    q(c, "INSERT INTO t VALUES ('2026-12-11 11:15:00','CCC',9)")
    time.sleep(1.2)
    c2 = c
    cur = c.cursor(); cur.execute("SELECT %s", (1,)); cur.fetchall()
    print("after param SELECT %s, log auto:", s.log.read_text(errors='replace').count("AUTO_REFRESH"), flush=True)
    print("amv after param:", try_sql(c, "SELECT * FROM amv ORDER BY 1,2"), flush=True)
    # multi-row insert maybe triggers at entry; use simple SELECT to trigger eventually
    cur.execute("SELECT 1"); cur.fetchall()
    print("amv after plain SELECT 1:", try_sql(c, "SELECT * FROM amv ORDER BY 1,2"), flush=True)
finally:
    s.stop()
