#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
s = Server(int(sys.argv[1]) if len(sys.argv) > 1 else 19776, "cet").start()
pg = pgconn()
for eng, name in [(s.cur, "ES"), (pg.cursor(), "PG")]:
    print(name, "set:", run(eng, "SET TIME ZONE 'CET'"))
    for q in [
      "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text",
      "SELECT to_char(TIMESTAMPTZ '2024-06-15 12:00:00+00','TZ OF HH24')",
      "SELECT extract(timezone FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')::text",
    ]:
        print(name, q, run(eng, q))
s.stop(); pg.close()
