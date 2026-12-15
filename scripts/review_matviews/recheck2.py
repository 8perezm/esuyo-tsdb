#!/usr/bin/env python3
import sys, os, time, threading, random
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def mk(name):
    s = Server(name); c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    return s, c

def mom():
    print("=== matview-over-matview minimal ===", flush=True)
    s, c = mk("rc_mom")
    try:
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5),('2026-12-11 10:30:00','BBB',7),('2026-12-11 11:20:00','AAA',9)")
        q(c, "CREATE MATERIALIZED VIEW m1 AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        q(c, "CREATE MATERIALIZED VIEW m2 AS SELECT date_trunc('day', ts) AS d, SUM(s) AS tot, COUNT(*) AS n FROM m1 GROUP BY date_trunc('day', ts)")
        print("m1 before:", rows_sorted(c, "SELECT * FROM m1"), flush=True)
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:45:00','BBB',13)")
        print("refresh m1:", try_sql(c, "REFRESH MATERIALIZED VIEW m1")[0], flush=True)
        print("m1 after:", rows_sorted(c, "SELECT * FROM m1"), flush=True)
        print("refresh m2:", try_sql(c, "REFRESH MATERIALIZED VIEW m2")[0], flush=True)
        live = rows_sorted(c, "SELECT date_trunc('day', ts) AS d, SUM(s) AS tot, COUNT(*) AS n FROM m1 GROUP BY date_trunc('day', ts)")
        mv = rows_sorted(c, "SELECT * FROM m2")
        print("MATCH" if live==mv else "DIVERGED", "live:", live, "mv:", mv, flush=True)
    finally: s.stop()

def cascade():
    print("=== DROP MAT VIEW CASCADE with dependent child ===", flush=True)
    s, c = mk("rc_casc")
    try:
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW parent AS {Q}")
        q(c, f"CREATE MATERIALIZED VIEW child AS SELECT SUM(s) AS tot FROM parent")
        print("drop parent cascade:", try_sql(c, "DROP MATERIALIZED VIEW parent CASCADE"), flush=True)
        print("parent exists:", try_sql(c, "SELECT COUNT(*) FROM parent"), flush=True)
        print("child exists:", try_sql(c, "SELECT COUNT(*) FROM child"), flush=True)
    finally: s.stop()

def txref():
    print("=== REFRESH inside tx sees uncommitted rows and persists after rollback ===", flush=True)
    s, c = mk("rc_tx")
    try:
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        import psycopg
        c2 = psycopg.connect(s.dsn(), autocommit=False)
        cur = c2.cursor(); cur.execute("BEGIN")
        cur.execute("INSERT INTO t VALUES ('2026-12-11 10:45:00','AAA',9)")
        cur.execute("REFRESH MATERIALIZED VIEW mv")
        c2.rollback(); c2.close()
        print("base rows after rollback:", rows_sorted(c, "SELECT ts, SUM(qty) FROM t SAMPLE BY 1h"), flush=True)
        print("mv rows after rollback:", rows_sorted(c, "SELECT * FROM mv"), flush=True)
    finally: s.stop()

if __name__ == "__main__":
    mom(); cascade(); txref()
