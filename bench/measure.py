#!/usr/bin/env python3
"""Time the audit queries and a table of common queries over perf.

Usage: measure.py <port> <repeat> <label>
Prints one JSON object per query: label, query name, sql, times (s).
Run under ~/bench/run/quiet so builds/tests are held off during timing.
"""
import json
import statistics
import sys
import time

import psycopg

port = int(sys.argv[1])
repeat = int(sys.argv[2]) if len(sys.argv) > 2 else 3
label = sys.argv[3] if len(sys.argv) > 3 else "run"

QUERIES = [
    ("A_top10_px", "SELECT ts, sym, px FROM perf ORDER BY px DESC LIMIT 10"),
    ("B_group_ts_top3", "SELECT ts, count(*) FROM perf GROUP BY ts ORDER BY ts LIMIT 3"),
    ("C_count", "SELECT count(*) FROM perf"),
    ("D_group_sym", "SELECT sym, count(*) FROM perf GROUP BY sym ORDER BY sym"),
    ("E_group_sym_agg", "SELECT sym, avg(px), sum(qty) FROM perf GROUP BY sym ORDER BY sym"),
    ("F_one_sym_ts", "SELECT ts, sym, px FROM perf WHERE sym = 'S001' ORDER BY ts LIMIT 10"),
    ("G_filter_px", "SELECT ts, px FROM perf WHERE px > 50 ORDER BY px DESC LIMIT 10"),
    ("H_count_sym", "SELECT count(*) FROM perf WHERE sym = 'S001'"),
    ("I_minmax", "SELECT min(px), max(px), avg(px) FROM perf"),
    ("J_sum_qty", "SELECT sum(qty), count(qty) FROM perf"),
    ("K_distinct_sym", "SELECT DISTINCT sym FROM perf ORDER BY sym"),
    ("L_qty_top", "SELECT ts, qty FROM perf ORDER BY qty DESC LIMIT 10 OFFSET 100"),
]

conn = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres")
cur = conn.cursor()
# Verify the answer set of the two main queries once (correctness smoke).
cur.execute(QUERIES[0][1])
rows_a = cur.fetchall()
cur.execute(QUERIES[1][1])
rows_b = cur.fetchall()
print(json.dumps({"label": label, "verify": {
    "A_rows": len(rows_a), "A_top_px": float(rows_a[0][2]),
    "B_rows": len(rows_b), "B_counts": [int(r[1]) for r in rows_b],
}}), flush=True)

for name, sql in QUERIES:
    times = []
    for _ in range(repeat):
        t = time.perf_counter()
        cur.execute(sql)
        cur.fetchall()
        times.append(time.perf_counter() - t)
    print(json.dumps({"label": label, "query": name, "sql": sql,
                      "times": [round(t, 4) for t in times],
                      "median": round(statistics.median(times), 4)}), flush=True)

# Insert cost: 1000 rows in one statement, repeated 3 times.
ins_times = []
for k in range(3):
    vals = []
    for i in range(1000):
        vals.append(f"('2026-01-06 09:30:{i//1000000:02d}.{i%1000000:06d}', 'S{i%50:03d}', {i%100}.5, {i})")
    t = time.perf_counter()
    cur.execute("INSERT INTO perf VALUES " + ", ".join(vals))
    conn.commit()
    ins_times.append(time.perf_counter() - t)
print(json.dumps({"label": label, "query": "M_insert_1000",
                  "times": [round(t, 4) for t in ins_times],
                  "median": round(statistics.median(ins_times), 4)}), flush=True)

conn.close()
