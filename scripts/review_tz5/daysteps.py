#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
s = Server(int(sys.argv[1]) if len(sys.argv) > 1 else 19778, "day").start()
pg = pgconn()
for z in ["UTC","America/New_York","Europe/Dublin","Australia/Lord_Howe"]:
    for eng, name in [(s.cur,"ES"),(pg.cursor(),"PG")]:
        run(eng, "SET TIME ZONE '%s'" % z)
    for iv in ["1 day","24 hours"]:
        q = ("SELECT ts::text FROM generate_series(TIMESTAMPTZ '2024-03-08 12:00:00+00', "
             "TIMESTAMPTZ '2024-03-12 12:00:00+00', interval '%s') AS g(ts) ORDER BY 1" % iv)
        er,ee = run(s.cur,q); pr,pe = run(pg.cursor(),q)
        print("%s %-9s %s ES=%s %s PG=%s %s MATCH=%s" % (z,iv,"gen",er,ee,pr,pe,er==pr), flush=True)
    q = "SELECT date_bin('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00', TIMESTAMPTZ '2024-11-01 00:00:00+00')::text"
    print(z, "date_bin", run(s.cur,q), run(pg.cursor(),q), flush=True)
s.stop(); pg.close()
