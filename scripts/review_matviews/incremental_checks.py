#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted, WORK

def show(label, v): print(label, "=>", v, flush=True)

def check_mv(name, mv_query, steps, order="SELECT * FROM mv ORDER BY 1,2,3"):
    s = Server(name)
    try:
        c = s.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        for sql in steps.get("seed", []): q(c, sql)
        ok, r = try_sql(c, f"CREATE MATERIALIZED VIEW mv AS {mv_query}")
        show(name+" create", (ok, r if not ok else "ok"))
        if not ok: return
        def cmp(tag):
            live = rows_sorted(c, mv_query)
            got = rows_sorted(c, "SELECT * FROM mv")
            show(name+" "+tag+(" MATCH" if live==got else " DIVERGED"), "" if live==got else {"live":live,"mv":got})
        cmp("initial")
        for i, sql in enumerate(steps.get("after", [])):
            ok, r = try_sql(c, sql)
            if not ok: show(name+f" step{i} sql failed", (sql, r)); continue
            ok, r = try_sql(c, "REFRESH MATERIALIZED VIEW mv")
            if not ok: show(name+f" step{i} refresh failed", (sql, r)); continue
            live = rows_sorted(c, mv_query)
            got = rows_sorted(c, "SELECT * FROM mv")
            if live != got:
                show(name+f" step{i} DIVERGED after [{sql}]", {"live":live,"mv":got})
                return
        show(name+" ALL MATCH", "")
    finally:
        s.stop()

# A. non-bucket group key first
check_mv("grporder",
    "SELECT sym, date_trunc('hour', ts) AS bucket, SUM(qty), COUNT(*) FROM t GROUP BY sym, date_trunc('hour', ts)",
    {"seed": ["INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5,1),('2026-12-11 10:45:00','BBB',7,1)"],
     "after": ["INSERT INTO t VALUES ('2026-12-11 11:15:00','AAA',9,1),('2026-12-11 10:20:00','AAA',3,1)"]})

# B. bucket first with NULL symbol key, avg/min/max/count
check_mv("nullkey",
    "SELECT date_trunc('hour', ts) AS bucket, sym, SUM(qty), AVG(px), MIN(qty), MAX(qty), COUNT(*) FROM t GROUP BY date_trunc('hour', ts), sym",
    {"seed": ["INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',1.5,5),('2026-12-11 10:16:00',NULL,2.5,7)"],
     "after": ["INSERT INTO t VALUES ('2026-12-11 10:17:00',NULL,3.5,9)"]})

# C. updates changing timestamp/symbol
check_mv("updstamp",
    "SELECT ts, sym, SUM(qty), COUNT(*) FROM t SAMPLE BY 1h",
    {"seed": ["INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',1,5),('2026-12-11 11:15:00','AAA',1,7)"],
     "after": ["UPDATE t SET ts = '2026-12-11 11:20:00', qty = 50 WHERE ts = '2026-12-11 10:15:00'",
               "UPDATE t SET sym = 'BBB' WHERE ts = '2026-12-11 11:20:00'"]})

# D. delete / truncate / late old partition
check_mv("mutate",
    "SELECT ts, sym, SUM(qty), COUNT(*) FROM t SAMPLE BY 1h",
    {"seed": ["INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',1,5),('2026-12-12 10:15:00','BBB',1,7)"],
     "after": ["INSERT INTO t VALUES ('2026-12-11 10:45:00','AAA',1,3)",
               "DELETE FROM t WHERE qty = 7",
               "INSERT INTO t VALUES ('2026-12-10 09:00:00','CCC',1,11)",
               "TRUNCATE t",
               "INSERT INTO t VALUES ('2026-12-13 10:00:00','AAA',1,1)"]})

# E. week/month buckets spanning partition days
check_mv("spanweek",
    "SELECT date_trunc('month', ts) AS bucket, SUM(qty), COUNT(*) FROM t GROUP BY date_trunc('month', ts)",
    {"seed": ["INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',1,5),('2026-12-31 23:30:00','AAA',1,7)"],
     "after": ["INSERT INTO t VALUES ('2026-12-01 00:01:00','AAA',1,3)",
               "INSERT INTO t VALUES ('2026-11-30 23:59:00','AAA',1,13)"]})

# F. float sum order sensitivity (incremental recompute vs live)
check_mv("floatsum",
    "SELECT ts, SUM(px) AS s, AVG(px) AS a FROM t SAMPLE BY 1h",
    {"seed": ["INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',1e16,1),('2026-12-11 10:16:00','AAA',1.0,1),('2026-12-11 10:17:00','BBB',-1e16,1)"],
     "after": ["INSERT INTO t VALUES ('2026-12-11 10:18:00','CCC',3.0,1)"]})

# G. empty base then append
check_mv("emptybase",
    "SELECT ts, sym, SUM(qty), COUNT(*) FROM t SAMPLE BY 1h",
    {"seed": [],
     "after": ["INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',1,5)"]})

# H. ALTER add/drop/rename column on base
check_mv("alteradd",
    "SELECT ts, sym, SUM(qty), COUNT(*) FROM t SAMPLE BY 1h",
    {"seed": ["INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',1,5)"],
     "after": ["ALTER TABLE t ADD COLUMN extra LONG",
               "INSERT INTO t VALUES ('2026-12-11 10:20:00','AAA',1,5,99)"]})
