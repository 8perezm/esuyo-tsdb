#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
s = Server(int(sys.argv[1]) if len(sys.argv) > 1 else 19774, "zn").start()
pg = pgconn()
for z in ["CET","EET","WET","MET","EST","MST","HST","GMT","UTC","Zulu","zulu",
          "Universal","Factory","<+05>-05","UTC+3","EST5EDT"]:
    q = "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '%s')::text" % z
    er, ee = run(s.cur, q)
    pr, pe = run(pg.cursor(), q)
    print("ZONE %-12s ES=%s %s | PG=%s %s" % (z, er, ee, pr, pe), flush=True)
for z in ["CET","EET","WET","MET","Zulu","zulu","Universal"]:
    er, ee = run(s.cur, "SET TIME ZONE '%s'" % z)
    pr, pe = run(pg.cursor(), "SET TIME ZONE '%s'" % z)
    sr, _ = run(s.cur, "SHOW TIME ZONE"); sr2, _ = run(pg.cursor(), "SHOW TIME ZONE")
    print("SET %-12s ES=%s %s SHOW %s | PG=%s %s SHOW %s" % (z, er, ee, sr, pr, pe, sr2), flush=True)
s.stop(); pg.close()
