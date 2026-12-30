#!/usr/bin/env python3
"""Micro-probes: which expression forms fall off the vectorized path?"""
import sys
import time
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_acceptance as R  # noqa: E402

QUERIES = [
    ("avg(px) baseline", "SELECT sym, avg(px) FROM trades GROUP BY sym"),
    ("avg(bsz*1.0/(bsz+asz)) decimal literal",
     "SELECT sym, avg(bsz * 1.0 / (bsz + asz)) FROM quotes GROUP BY sym"),
    ("avg(bsz::double/(bsz+asz)) cast",
     "SELECT sym, avg(bsz::double / (bsz + asz)) FROM quotes GROUP BY sym"),
    ("avg(px*1.0) decimal literal on double col",
     "SELECT sym, avg(px * 1.0) FROM trades GROUP BY sym"),
    ("avg(px+0.0) decimal literal add",
     "SELECT sym, avg(px + 0.0) FROM trades GROUP BY sym"),
    ("count distinct venue", "SELECT sym, count(DISTINCT venue) "
     "FROM trades GROUP BY sym"),
    ("extract hour group", "SELECT extract(hour from ts) AS h, count(*) "
     "FROM trades GROUP BY h"),
]

_bench = Path.home() / "bench" / "fa"
s = R.Server(str(_bench / "bin" / "esuyo-server"),
             str(_bench / "data" / "1m"), 19811)
s.start()
try:
    c = psycopg.connect(s.dsn, autocommit=True)
    cur = c.cursor()
    for label, q in QUERIES:
        for trial in range(2):
            t0 = time.monotonic()
            cur.execute(q)
            rows = cur.fetchall()
            print(f"{label} trial{trial}: {time.monotonic()-t0:.3f}s rows={len(rows)}")
finally:
    s.stop()
