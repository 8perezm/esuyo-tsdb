#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
s = Server(int(sys.argv[1]) if len(sys.argv) > 1 else 19780, "g24").start()
pg = pgconn()
QS = [
 "SELECT (TIMESTAMPTZ '2024-03-09 12:00:00+00' + interval '24 hours')::text",
 "SELECT (TIMESTAMPTZ '2024-03-09 12:00:00+00' + interval '1 day')::text",
 "SELECT ts::text FROM generate_series(TIMESTAMPTZ '2024-03-09 12:00:00+00', TIMESTAMPTZ '2024-03-11 12:00:00+00', interval '24 hours') g(ts) ORDER BY 1",
 "SELECT ts::text FROM generate_series(TIMESTAMPTZ '2024-11-01 12:00:00+00', TIMESTAMPTZ '2024-11-03 12:00:00+00', interval '24 hours') g(ts) ORDER BY 1",
 "SELECT ts::text FROM generate_series(TIMESTAMPTZ '2024-11-01 12:00:00+00', TIMESTAMPTZ '2024-11-03 12:00:00+00', interval '1 day') g(ts) ORDER BY 1",
]
for q in QS:
    for eng,name in [(s.cur,"ES"),(pg.cursor(),"PG")]:
        run(eng,"SET TIME ZONE 'America/New_York'")
    print("Q", q, "\n  ES", run(s.cur,q), "\n  PG", run(pg.cursor(),q), flush=True)
s.stop(); pg.close()
