#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def meta(s):
    p = s.dir/".matviews"/"mv.meta"
    return [ln for ln in p.read_text().splitlines() if ln.startswith("watermarks")]

def scenario(name, setup, steps, Q="SELECT ts, sym, SUM(qty) AS s, COUNT(*) AS c FROM t SAMPLE BY 1h"):
    print("===", name, "===", flush=True)
    s = Server(name)
    try:
        c = s.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        q(c, setup)
        q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        print(" init meta:", meta(s), flush=True)
        for desc, sql in steps:
            ok, r = try_sql(c, sql)
            if not ok: print(f" {desc}: ERR {r}", flush=True); continue
            if sql.startswith("REFRESH"):
                live = rows_sorted(c, Q); mv = rows_sorted(c, "SELECT * FROM mv")
                print(f" {desc}: {'MATCH' if live==mv else 'DIVERGED'} meta={meta(s)}", flush=True)
                if live != mv:
                    print("   live:", live, flush=True)
                    print("   mv  :", mv, flush=True)
            else:
                print(f" {desc}: ok", flush=True)
    finally:
        s.stop()

base = "INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',5),('2026-12-11 10:15:00','AAA',6),('2026-12-11 11:05:00','AAA',7),('2026-12-11 11:15:00','BBB',8)"
scenario("rep_upd", base, [
    ("upd1", "UPDATE t SET qty = qty + 100 WHERE ts = '2026-12-11 10:05:00'"),
    ("REFRESH1", "REFRESH MATERIALIZED VIEW mv"),
    ("upd2", "UPDATE t SET qty = 1 WHERE ts = '2026-12-11 10:05:00'"),
    ("REFRESH2", "REFRESH MATERIALIZED VIEW mv"),
    ("upd3", "UPDATE t SET qty = 2 WHERE ts = '2026-12-11 11:15:00'"),
    ("REFRESH3", "REFRESH MATERIALIZED VIEW mv"),
])
scenario("rep_del", base, [
    ("del1", "DELETE FROM t WHERE ts = '2026-12-11 10:05:00'"),
    ("REFRESH1", "REFRESH MATERIALIZED VIEW mv"),
    ("del2", "DELETE FROM t WHERE ts = '2026-12-11 11:15:00'"),
    ("REFRESH2", "REFRESH MATERIALIZED VIEW mv"),
    ("del3", "DELETE FROM t WHERE ts = '2026-12-11 11:05:00'"),
    ("REFRESH3", "REFRESH MATERIALIZED VIEW mv"),
])
scenario("trunc_after_del", base, [
    ("del1", "DELETE FROM t WHERE ts = '2026-12-11 11:15:00'"),
    ("REFRESH1", "REFRESH MATERIALIZED VIEW mv"),
    ("TRUNCATE", "TRUNCATE t"),
    ("insert", "INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',9)"),
    ("REFRESH2", "REFRESH MATERIALIZED VIEW mv"),
])
scenario("trunc_after_upd", base, [
    ("upd1", "UPDATE t SET qty = 99 WHERE ts = '2026-12-11 10:05:00'"),
    ("REFRESH1", "REFRESH MATERIALIZED VIEW mv"),
    ("TRUNCATE", "TRUNCATE t"),
    ("insert", "INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',9)"),
    ("REFRESH2", "REFRESH MATERIALIZED VIEW mv"),
])
scenario("ins_after_upd", base, [
    ("upd1", "UPDATE t SET qty = 99 WHERE ts = '2026-12-11 10:05:00'"),
    ("REFRESH1", "REFRESH MATERIALIZED VIEW mv"),
    ("ins", "INSERT INTO t VALUES ('2026-12-11 12:05:00','CCC',3)"),
    ("upd2", "UPDATE t SET qty = 1 WHERE ts = '2026-12-11 10:05:00'"),
    ("REFRESH2", "REFRESH MATERIALIZED VIEW mv"),
])
