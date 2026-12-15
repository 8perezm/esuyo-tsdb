#!/usr/bin/env python3
import sys, os, re
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def meta(s):
    p = s.dir/".matviews"/"mv.meta"
    return [ln for ln in p.read_text().splitlines() if ln.startswith("watermarks") or ln.startswith("invalid") or ln.startswith("sources")]

def cmp(c, Q, tag):
    live = rows_sorted(c, Q); mv = rows_sorted(c, "SELECT * FROM mv")
    print(f"  {tag}: {'MATCH' if live==mv else 'DIVERGED'}", flush=True)
    if live != mv:
        print("    live:", live[:8], flush=True)
        print("    mv  :", mv[:8], flush=True)
    return live == mv

s = Server("upd")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',5),('2026-12-11 11:05:00','AAA',7),('2026-12-11 11:10:00','BBB',3),('2026-12-12 10:05:00','AAA',9)")
    Q = "SELECT ts, sym, SUM(qty) AS s, COUNT(*) AS c FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
    print("initial meta:", meta(s), flush=True)
    cmp(c, Q, "initial")
    print("1) UPDATE qty = qty + 100 WHERE sym='AAA'", flush=True)
    print(" update:", try_sql(c, "UPDATE t SET qty = qty + 100 WHERE sym = 'AAA'"), flush=True)
    print(" meta after update:", meta(s), flush=True)
    print(" refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
    print(" meta after refresh:", meta(s), flush=True)
    cmp(c, Q, "after update+refresh")
    print(" refresh again:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
    cmp(c, Q, "after second refresh")
    print("2) UPDATE single row by ts", flush=True)
    print(" update:", try_sql(c, "UPDATE t SET qty = 42 WHERE ts = '2026-12-11 10:05:00'"), flush=True)
    print(" refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
    cmp(c, Q, "after single-row update+refresh")
    print("3) DELETE one row", flush=True)
    print(" delete:", try_sql(c, "DELETE FROM t WHERE sym='BBB'"), flush=True)
    print(" meta after delete:", meta(s), flush=True)
    print(" refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
    cmp(c, Q, "after delete+refresh")
    print("4) INSERT into updated bucket", flush=True)
    print(" insert:", try_sql(c, "INSERT INTO t VALUES ('2026-12-11 10:30:00','AAA',1)"), flush=True)
    print(" refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
    cmp(c, Q, "after insert+refresh")
    print("5) delete all rows one partition bucket", flush=True)
    print(" delete:", try_sql(c, "DELETE FROM t WHERE ts >= '2026-12-12 00:00:00' AND ts < '2026-12-13 00:00:00'"), flush=True)
    print(" refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
    cmp(c, Q, "after delete day+refresh")
    print("6) TRUNCATE then insert", flush=True)
    print(" truncate:", try_sql(c, "TRUNCATE t"), flush=True)
    print(" insert:", try_sql(c, "INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',5)"), flush=True)
    print(" refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
    cmp(c, Q, "after truncate+insert+refresh")
finally:
    s.stop()
