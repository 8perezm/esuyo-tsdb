#!/usr/bin/env python3
"""Median-of-N warm timings for the daily-bars / VWAP benchmark queries.

Usage: bars_bench.py <port> <label> [n]

Connects to a running esuyo-server on 127.0.0.1:<port> that has the copied
50M-trade benchmark database loaded. Prints one line per query:
    <label> <qid> median_s=<...> all=[...]
and a short sha256 of the ordered rows so before/after results can be
checked for equality.
"""
import sys, os, time, hashlib, statistics

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

QUERIES = {
    "Q0_plain_sum_avg": "SELECT SUM(price) AS s, AVG(price) AS a FROM trades",
    "Q1_count": "SELECT COUNT(*) AS n FROM trades",
    "Q2_group_sym": "SELECT sym, AVG(price) AS avg_price, SUM(size) AS total_size, COUNT(*) AS n FROM trades GROUP BY sym ORDER BY sym",
    "Q4_sample_1d": "SELECT ts, sym, FIRST(price) AS open, MAX(price) AS high, MIN(price) AS low, LAST(price) AS close, SUM(size) AS volume, COUNT(*) AS n FROM trades SAMPLE BY 1d ORDER BY ts, sym",
    "Q5_1m_one_sym": "SELECT ts, sym, FIRST(price) AS open, MAX(price) AS high, MIN(price) AS low, LAST(price) AS close, SUM(size) AS volume, COUNT(*) AS n FROM trades WHERE sym = 'SYM042' AND ts >= '2026-01-07 00:00:00' AND ts < '2026-01-08 00:00:00' SAMPLE BY 1m ORDER BY ts",
    "Q6_vwap_sym_day": "SELECT sym, date_trunc('day', ts) AS day, SUM(price * size) / SUM(size) AS vwap, SUM(size) AS volume FROM trades GROUP BY sym, date_trunc('day', ts) ORDER BY day, sym",
    "Q7_latest_sym": "SELECT sym, ts, price, size, exchange FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
    "Q9_top10": "SELECT sym, SUM(size) AS volume FROM trades GROUP BY sym ORDER BY volume DESC, sym LIMIT 10",
}


def ser(v):
    if v is None:
        return "NULL"
    if hasattr(v, "isoformat"):
        return v.isoformat(sep=" ")
    return str(v)


def main():
    port = int(sys.argv[1])
    label = sys.argv[2]
    n = int(sys.argv[3]) if len(sys.argv) > 3 else 5
    conn = psycopg.connect(host="127.0.0.1", port=port, dbname="esuyo",
                           user="esuyo", autocommit=True, connect_timeout=30)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM trades")
            print(f"{label} rows={cur.fetchone()[0]}", flush=True)
        for qid, sql in QUERIES.items():
            times = []
            rows = None
            with conn.cursor() as cur:
                try:
                    cur.execute(sql)  # warm-up (uncounted)
                    rows = cur.fetchall()
                except Exception as e:
                    print(f"{label} {qid} ERROR warmup: {type(e).__name__}: {e}", flush=True)
                    continue
                for _ in range(n):
                    t0 = time.perf_counter()
                    cur.execute(sql)
                    r = cur.fetchall()
                    times.append(time.perf_counter() - t0)
                    if r != rows:
                        print(f"{label} {qid} WARNING nondeterministic rows", flush=True)
            digest = hashlib.sha256(repr([[ser(x) for x in row] for row in rows]).encode()).hexdigest()[:16]
            print(f"{label} {qid} median_s={statistics.median(times):.4f} all={[round(t,4) for t in times]} rows={len(rows)} sha={digest}", flush=True)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
