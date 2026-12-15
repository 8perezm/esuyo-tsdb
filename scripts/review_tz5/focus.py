#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *

s = Server(int(sys.argv[1]) if len(sys.argv) > 1 else 19770, "focus").start()
pg = pgconn()
Q = [
 "select (timestamp '1850-06-15 12:00:00')::text",
 "select (timestamp '0001-01-01 00:00:00')::text",
 "select (timestamptz '1850-06-15 12:00:00+00')::text",
 "select extract(year from timestamp '1850-06-15 12:00:00')",
 "select extract(year from timestamp '2100-06-15 12:00:00')",
 "select extract(year from timestamp '2263-01-01 00:00:00')",
 "select pg_typeof(to_timestamp(0))::text",
 "select to_timestamp(0)::text",
 "select to_char(timestamp '2024-06-15 13:30:45.123456','MILLISECONDS')",
 "select to_char(timestamp '2024-06-15 13:30:45.123456','FX')",
 "select to_char(timestamp '2024-06-15 13:30:45.123456','FXYYYY')",
 "select date_bin('1 hour', timestamptz '2024-03-10 06:30:00+00', timestamptz '2024-03-10 00:00:00+00')::text",
]
for q in Q:
    er, ee = s.q(q)[:2]
    pr, pe = run(pg.cursor(), q)
    print("Q", q, "\n  ES", er, ee, "\n  PG", pr, pe, flush=True)
for style in ["postgres","postgres_verbose","sql_standard","iso_8601"]:
    q1 = "set intervalstyle to '%s'" % style
    for eng, name in [(s.cur, "ES"), (pg.cursor(), "PG")]:
        r, e = run(eng, q1)
        r2, e2 = run(eng, "select (interval '1 year 2 mons 3 days 04:05:06.789')::text")
        print("IV", name, style, "set:", r, e, "val:", r2, e2, flush=True)
s.stop(); pg.close()
