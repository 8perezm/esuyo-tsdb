#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
import psycopg
s = Server("autoprep")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, "ALTER TABLE t DROP COLUMN qty")
    time.sleep(1.2)
    def warns(): return s.log.read_text(errors="replace").count("AUTO_REFRESH of materialized view")
    # raw connection with prepare_threshold=None
    c2 = psycopg.connect(s.dsn(), autocommit=True, prepare_threshold=None, connect_timeout=5)
    for i in range(8):
        try_sql(c2, "SELECT 1")
        print(f"noprepare select {i} warns={warns()}", flush=True)
        time.sleep(0.05)
    # new default connection (first execution unique sql)
    c3 = psycopg.connect(s.dsn(), autocommit=True, connect_timeout=5)
    for i in range(3):
        try_sql(c3, "SELECT 1")
        print(f"newconn select {i} warns={warns()}", flush=True)
    # fresh unique SQL on prepared conn c3
    read = try_sql(c3, "SELECT * FROM amv")
    print("read amv on c3:", read, "warns=", warns(), flush=True)
    time.sleep(0.2)
    print("after wait warns=", warns(), flush=True)
    print("--- now ALTER ---", flush=True)
    q(c3, "ALTER TABLE t ADD COLUMN qty LONG")
    print("after alter warns=", warns(), flush=True)
    time.sleep(0.2)
    print("after sleep warns=", warns(), flush=True)
    q(c3, "INSERT INTO t VALUES ('2026-12-11 11:15:00','BBB',9)")
    print("after insert warns=", warns(), flush=True)
    q(c3, "DROP MATERIALIZED VIEW amv")
    q(c3, f"CREATE MATERIALIZED VIEW b1 WITH (AUTO_REFRESH = '1s') AS {Q}")
    time.sleep(1.2)
    q(c3, "INSERT INTO t VALUES ('2026-12-11 12:15:00','CCC',11)")
    print("b1 before wait:", try_sql(c3, "SELECT * FROM b1"), "warns=", warns(), flush=True)
    time.sleep(1.2)
    print("b1 after wait:", try_sql(c3, "SELECT * FROM b1"), "warns=", warns(), flush=True)
finally:
    s.stop()
