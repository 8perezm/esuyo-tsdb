#!/usr/bin/env python3
"""EXPLAIN shapes for the slowest-at-100M catalogue queries (diagnosis)."""
import sys
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_acceptance as R  # noqa: E402

QUERIES = [
    ("A02 fast avg", "SELECT sym, avg(px) FROM trades GROUP BY sym"),
    ("P-quote-imbalance slow", "SELECT sym, avg(bsz * 1.0 / (bsz + asz)) "
     "FROM quotes GROUP BY sym"),
    ("A10 count-distinct slow", "SELECT sym, count(DISTINCT venue) "
     "FROM trades GROUP BY sym"),
    ("K04 extract-hour slow", "SELECT extract(hour from ts) AS h, count(*) "
     "FROM trades GROUP BY h"),
    ("D06 asof-agg", "SELECT t.sym, avg(q.ask - q.bid) FROM trades t "
     "ASOF JOIN quotes q ON (t.sym = q.sym) GROUP BY t.sym"),
    ("E01 window-join count", "SELECT t.sym, t.ts, count(q.bid) FROM trades t "
     "WINDOW JOIN quotes q ON (t.sym = q.sym) "
     "RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING"),
    ("H-spread median", "SELECT sym, median(ask - bid) FROM quotes "
     "GROUP BY sym"),
]

_bench = Path.home() / "bench" / "fa"
s = R.Server(str(_bench / "bin" / "esuyo-server"),
             str(_bench / "data" / "1m"), 19811)
s.start()
try:
    c = psycopg.connect(s.dsn, autocommit=True)
    cur = c.cursor()
    for label, q in QUERIES:
        print(f"--- {label}")
        try:
            cur.execute("EXPLAIN " + q)
            for row in cur.fetchall():
                print("   ", row[0])
        except Exception as e:  # noqa: BLE001
            print("    ERR", str(e)[:200])
finally:
    s.stop()
