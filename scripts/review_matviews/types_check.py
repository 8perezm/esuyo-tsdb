#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted
s = Server("types")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMPTZ, d DATE, tm TIME, tsn TIMESTAMP, sym SYMBOL, qty LONG, x DOUBLE, n NUMERIC(10,2))")
    q(c, "INSERT INTO t VALUES ('2026-03-08 06:30:00+00','2026-03-08','10:20:30','2026-03-08 06:30:00','AAA',5,1.5,2.50)")
    print("live desc:", [(d.name, d.type_code) for d in c.execute("SELECT * FROM t").description], flush=True)
    print("create:", try_sql(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, d, tm, tsn, sym, qty, x, n FROM t"), flush=True)
    print("mv desc:", [(d.name, d.type_code) for d in c.execute("SELECT * FROM mv").description], flush=True)
    print("info schema live:", q(c, "SELECT column_name, data_type, numeric_precision, numeric_scale, datetime_precision FROM information_schema.columns WHERE table_name='t' ORDER BY ordinal_position"), flush=True)
    print("info schema mv:", q(c, "SELECT column_name, data_type, numeric_precision, numeric_scale, datetime_precision FROM information_schema.columns WHERE table_name='mv' ORDER BY ordinal_position"), flush=True)
    print("mv row:", q(c, "SELECT * FROM mv"), flush=True)
    print("live row:", q(c, "SELECT ts, d, tm, tsn, sym, qty, x, n FROM t"), flush=True)
finally:
    s.stop()
