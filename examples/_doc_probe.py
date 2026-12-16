#!/usr/bin/env python3
"""Verification helper for small steps in docs/GETTING-STARTED.md.

Usage: python3 _doc_probe.py {tz|drop|fresh}
  tz    - show that an offset-bearing literal is normalised to UTC
  drop  - drop trades/quotes and confirm the connection still works
  fresh - confirm a never-used data directory accepts a SELECT 1
Not part of the dataset example; used to verify the guide end to end.
"""
import sys
import psycopg

c = psycopg.connect(
    "host=127.0.0.1 port=19650 dbname=esuyo user=esuyo password=owner-pw",
    autocommit=True,
)
cur = c.cursor()
step = sys.argv[1]
if step == "tz":
    # Offset-bearing CSV values: server normalises; loader needs --tz convert-utc.
    cur.execute("CREATE TABLE IF NOT EXISTS tzt (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
    cur.execute("INSERT INTO tzt VALUES ('2026-12-11T10:00:00+01:00', 'AAPL', 100.0)")
    print("offset insert ->", cur.execute("SELECT * FROM tzt").fetchall())
elif step == "drop":
    for name in ("trades", "quotes"):
        cur.execute(f"DROP TABLE IF EXISTS {name}")
    print("tables dropped; SELECT 1 ->", cur.execute("SELECT 1").fetchone())
elif step == "fresh":
    print("fresh db connection ->", cur.execute("SELECT 1").fetchone())
else:
    raise SystemExit(f"unknown step {step}")
