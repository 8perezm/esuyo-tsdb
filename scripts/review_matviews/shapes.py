#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def run(c, sql):
    ok, r = try_sql(c, sql)
    if not ok: print("ERR", sql, "=>", getattr(r,'sqlstate',None), r, flush=True)
    return ok, r

def check(s, name, mv_sql, refresh_sql, live_sql, sorted_sql):
    c = s.conn()
    ok, r = run(c, mv_sql)
    if not ok: return
    def cmp(tag):
        ok, live = run(c, live_sql)
        ok2, mv = run(c, "SELECT * FROM "+name)
        if not ok or not ok2: return
        a = sorted(live, key=str); b = sorted(mv, key=str)
        print(f"{name} {tag}: {'MATCH' if a==b else 'DIVERGED'}", flush=True)
        if a!=b: print("  live:", live[:10], "\n  mv:", mv[:10], flush=True)
    cmp("initial")
    try: c.execute(refresh_sql[0])
    except Exception as e: print(name, "prep failed", e)
    ok, r = run(c, refresh_sql[1])
    if ok: cmp("after")

def main():
    s = Server("shapes")
    try:
        c = s.conn()
        run(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        run(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',1.0,5),('2026-12-11 10:30:00','BBB',2.0,7),('2026-12-11 11:20:00','AAA',3.0,9)")
        # join
        run(c, "CREATE TABLE u (sym SYMBOL, mult LONG)")
        run(c, "INSERT INTO u VALUES ('AAA',10),('BBB',20)")
        check(s, "mj",
              "CREATE MATERIALIZED VIEW mj AS SELECT t.sym, SUM(t.qty*u.mult) AS s FROM t JOIN u ON t.sym=u.sym GROUP BY t.sym",
              ("INSERT INTO t VALUES ('2026-12-12 10:00:00','AAA',1.0,2)", "REFRESH MATERIALIZED VIEW mj"),
              "SELECT t.sym, SUM(t.qty*u.mult) AS s FROM t JOIN u ON t.sym=u.sym GROUP BY t.sym", None)
        # limit/order by
        check(s, "ml",
              "CREATE MATERIALIZED VIEW ml AS SELECT ts, sym, qty FROM t ORDER BY qty DESC LIMIT 2",
              ("INSERT INTO t VALUES ('2026-12-12 11:00:00','CCC',1.0,100)", "REFRESH MATERIALIZED VIEW ml"),
              "SELECT ts, sym, qty FROM t ORDER BY qty DESC LIMIT 2", None)
        # window
        check(s, "mw",
              "CREATE MATERIALIZED VIEW mw AS SELECT ts, sym, ROW_NUMBER() OVER (ORDER BY ts, sym) AS rn FROM t",
              ("INSERT INTO t VALUES ('2026-12-12 12:00:00','AAA',1.0,1)", "REFRESH MATERIALIZED VIEW mw"),
              "SELECT ts, sym, ROW_NUMBER() OVER (ORDER BY ts, sym) AS rn FROM t", None)
        # view over base -> matview over view
        run(c, "CREATE VIEW v AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        check(s, "mvv",
              "CREATE MATERIALIZED VIEW mvv AS SELECT ts, sym, SUM(s) AS ss FROM v GROUP BY ts, sym",
              ("INSERT INTO t VALUES ('2026-12-11 10:45:00','AAA',1.0,11)", "REFRESH MATERIALIZED VIEW mvv"),
              "SELECT ts, sym, SUM(s) AS ss FROM v GROUP BY ts, sym", None)
        # matview over matview
        run(c, "DROP MATERIALIZED VIEW IF EXISTS m1")
        run(c, "DROP MATERIALIZED VIEW IF EXISTS m2")
        run(c, "CREATE MATERIALIZED VIEW m1 AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        run(c, "CREATE MATERIALIZED VIEW m2 AS SELECT date_trunc('day', ts) AS d, SUM(s) AS tot, COUNT(*) AS n FROM m1 GROUP BY date_trunc('day', ts)")
        def cmp2(tag):
            live1 = rows_sorted(c, "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
            m1 = rows_sorted(c, "SELECT * FROM m1")
            live2 = rows_sorted(c, "SELECT date_trunc('day', ts) AS d, SUM(qty) AS tot, COUNT(*) AS n FROM t GROUP BY date_trunc('day', ts)")
            # wait live2 counts rows, not rows of m1; use query over m1
            live2 = rows_sorted(c, "SELECT date_trunc('day', ts) AS d, SUM(s) AS tot, COUNT(*) AS n FROM m1 GROUP BY date_trunc('day', ts)")
            m2 = rows_sorted(c, "SELECT * FROM m2")
            print(f"m1/m2 {tag}: m1 {'MATCH' if live1==m1 else 'DIVERGED'} m2 {'MATCH' if live2==m2 else 'DIVERGED'}", flush=True)
            if live1!=m1: print(" live1:", live1, " m1:", m1, flush=True)
            if live2!=m2: print(" live2:", live2, " m2:", m2, flush=True)
        cmp2("initial")
        run(c, "INSERT INTO t VALUES ('2026-12-11 10:45:00','BBB',1.0,13)")
        run(c, "REFRESH MATERIALIZED VIEW m1")
        cmp2("after m1 refresh")
        run(c, "REFRESH MATERIALIZED VIEW m2")
        cmp2("after m2 refresh")
        # count distinct
        ok, r = run(c, "SELECT date_trunc('hour', ts) AS b, COUNT(DISTINCT qty) AS c FROM t GROUP BY date_trunc('hour', ts)")
        if ok: print("count distinct live:", r, flush=True)
        ok, r = run(c, "CREATE MATERIALIZED VIEW mcd AS SELECT date_trunc('hour', ts) AS b, COUNT(DISTINCT qty) AS c FROM t GROUP BY date_trunc('hour', ts)")
        if ok:
            run(c, "INSERT INTO t VALUES ('2026-12-11 10:50:00','AAA',1.0,5)")
            print("mcd refresh:", run(c, "REFRESH MATERIALIZED VIEW mcd"), flush=True)
            print("mcd match:", rows_sorted(c,"SELECT * FROM mcd") == rows_sorted(c,"SELECT date_trunc('hour', ts) AS b, COUNT(DISTINCT qty) AS c FROM t GROUP BY date_trunc('hour', ts)"), rows_sorted(c,"SELECT * FROM mcd"), flush=True)
        # aggregates with NULL/NaN/first/last
        for qtext, label in [
            ("SELECT date_trunc('hour', ts) AS b, COUNT(px) AS cp, COUNT(*) AS ca, SUM(px) AS sp, AVG(px) AS ap, MIN(px) AS mn, MAX(px) AS mx, FIRST(px) AS f, LAST(px) AS l FROM t GROUP BY date_trunc('hour', ts)", "agg"),
        ]:
            ok, r = run(c, qtext)
            print(label, "live:", r if ok else "unsupported", flush=True)
        # insert nulls/NaN?
        for sql in ["INSERT INTO t VALUES ('2026-12-11 10:20:00','AAA',NULL,1)",
                    "INSERT INTO t VALUES ('2026-12-11 10:21:00','AAA','NaN'::DOUBLE,2)"]:
            print("ins", sql, "=>", run(c, sql), flush=True)
        ok, r = try_sql(c, "CREATE MATERIALIZED VIEW magg AS SELECT date_trunc('hour', ts) AS b, COUNT(px) AS cp, COUNT(*) AS ca, SUM(px) AS sp, AVG(px) AS ap, MIN(px) AS mn, MAX(px) AS mx, FIRST(px) AS f, LAST(px) AS l FROM t GROUP BY date_trunc('hour', ts)")
        print("magg create:", ok, r, flush=True)
        if ok:
            run(c, "INSERT INTO t VALUES ('2026-12-11 10:22:00','AAA',5.0,3)")
            print("magg refresh:", run(c, "REFRESH MATERIALIZED VIEW magg"), flush=True)
            live = rows_sorted(c, "SELECT date_trunc('hour', ts) AS b, COUNT(px) AS cp, COUNT(*) AS ca, SUM(px) AS sp, AVG(px) AS ap, MIN(px) AS mn, MAX(px) AS mx, FIRST(px) AS f, LAST(px) AS l FROM t GROUP BY date_trunc('hour', ts)")
            mv = rows_sorted(c, "SELECT * FROM magg")
            print("magg match:", live==mv, flush=True)
            if live!=mv: print(" live:", live, "\n mv:", mv, flush=True)
    finally:
        s.stop()

if __name__ == "__main__":
    main()
