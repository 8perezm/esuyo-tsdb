#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def meta(s):
    p = s.dir/".matviews"/"mv.meta"
    return [ln for ln in p.read_text().splitlines() if ln.startswith("watermarks")]

def new_server(name):
    s = Server(name)
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',5),('2026-12-11 11:05:00','AAA',7),('2026-12-11 11:10:00','BBB',3)")
    Q = "SELECT ts, sym, SUM(qty) AS s, COUNT(*) AS c FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
    return s, c, Q

def do(name, steps):
    print("===", name, "===", flush=True)
    s, c, Q = new_server(name)
    try:
        print(" init meta:", meta(s), flush=True)
        for desc, sql in steps:
            ok, r = try_sql(c, sql)
            print(f" {desc}: ok={ok} {str(r)[:100] if not ok else ''}", flush=True)
            if desc.startswith("REFRESH"):
                print("   meta:", meta(s), flush=True)
                live = rows_sorted(c, Q); mv = rows_sorted(c, "SELECT * FROM mv")
                print(f"   {'MATCH' if live==mv else 'DIVERGED'}", flush=True)
                if live != mv: print("    live:", live, "\n    mv  :", mv, flush=True)
    finally:
        s.stop()

do("upd_ts", [("UPDATE by ts", "UPDATE t SET qty = 42 WHERE ts = '2026-12-11 10:05:00'"), ("REFRESH", "REFRESH MATERIALIZED VIEW mv")])
do("upd_sym", [("UPDATE by sym", "UPDATE t SET qty = qty + 1 WHERE sym = 'AAA'"), ("REFRESH", "REFRESH MATERIALIZED VIEW mv")])
do("upd_qty", [("UPDATE by qty", "UPDATE t SET qty = 42 WHERE qty = 5"), ("REFRESH", "REFRESH MATERIALIZED VIEW mv")])
do("del_ts", [("DELETE by ts", "DELETE FROM t WHERE ts = '2026-12-11 10:05:00'"), ("REFRESH", "REFRESH MATERIALIZED VIEW mv")])
do("trunc_insert", [("TRUNCATE", "TRUNCATE t"), ("INSERT", "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',9)"), ("REFRESH", "REFRESH MATERIALIZED VIEW mv")])
do("trunc_only", [("TRUNCATE", "TRUNCATE t"), ("REFRESH", "REFRESH MATERIALIZED VIEW mv")])
do("trunc_otherday", [("TRUNCATE", "TRUNCATE t"), ("INSERT other day", "INSERT INTO t VALUES ('2026-12-12 10:15:00','AAA',9)"), ("REFRESH", "REFRESH MATERIALIZED VIEW mv")])
