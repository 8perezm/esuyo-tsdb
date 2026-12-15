#!/usr/bin/env python3
"""Run examples/own_data_queries.sql against a live server and print timings.

    PYTHONPATH=$HOME/bench/pyclient python3 examples/run_queries.py \
        --dsn "host=127.0.0.1 port=19650 dbname=esuyo user=esuyo" \
        --limit 8
"""
from __future__ import annotations

import argparse
import time

import psycopg

QUERIES = [
    ("1  rows and volume per symbol", "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym"),
    ("2  VWAP per symbol", "SELECT sym, vwap(px, qty) AS vwap FROM trades GROUP BY sym ORDER BY sym"),
    ("3  wavg (weight first)", "SELECT sym, wavg(qty, px) AS wavg FROM trades GROUP BY sym ORDER BY sym"),
    ("4  30-minute bars", "SELECT ts, sym, avg(px), count(*), sum(qty) FROM trades SAMPLE BY 30m ORDER BY ts, sym"),
    ("5  VWAP in each bar", "SELECT ts, sym, vwap(px, qty) FROM trades SAMPLE BY 30m ORDER BY ts, sym"),
    ("6  FILL(NULL) empty bars", "SELECT ts, sym, avg(px), count(*) FROM trades WHERE ts < '2026-01-10' SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym"),
    ("7  last trade per symbol", "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"),
    ("8  last quote at or before trade", "SELECT t.sym, t.ts, t.px, q.px FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym"),
    ("9  quote VWAP in a window", "SELECT t.sym, t.ts, sum(q.px * q.qty) / sum(q.qty) AS wvwap FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING ORDER BY t.ts, t.sym"),
    ("10 recent trades", "SELECT ts, sym, px FROM trades WHERE ts >= '2026-01-05 09:30:00' AND ts < '2026-01-06' ORDER BY ts DESC LIMIT 5"),
]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dsn", required=True)
    p.add_argument("--limit", type=int, default=0)
    a = p.parse_args()
    with psycopg.connect(a.dsn, autocommit=True) as conn:
        cur = conn.cursor()
        for label, sql in QUERIES[:a.limit or None]:
            t0 = time.monotonic()
            cur.execute(sql)
            rows = cur.fetchall()
            secs = time.monotonic() - t0
            preview = rows[:3]
            print(f"{label}: {len(rows)} rows in {secs:.3f}s; first={preview}")
        print("declared cursor memory limit:", "off by default (--result-memory-limit-bytes 0)")


if __name__ == "__main__":
    main()
