#!/usr/bin/env python3
"""Generate the audit table perf(ts,sym,px,qty) with 10M rows.

Usage: gen_data.py <port> [nrows]
Timestamps are unique and ascending (1us step), so GROUP BY ts is a
high-cardinality key over sorted storage. px has few distinct values
(many ties) so ORDER BY ... LIMIT exercises tie stability.
"""
import sys
import time

import psycopg

port = int(sys.argv[1])
nrows = int(sys.argv[2]) if len(sys.argv) > 2 else 10_000_000
mode = sys.argv[3] if len(sys.argv) > 3 else "disk"

t0 = time.time()
conn = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres")
cur = conn.cursor()
cur.execute("DROP TABLE IF EXISTS perf")
if mode == "mem":
    # No CLUSTER BY and no SEAL: the partition stays in memory with the
    # ascending ts flag set, which is the sorted-storage GROUP BY shape.
    cur.execute("CREATE TABLE perf(ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
else:
    cur.execute("CREATE TABLE perf(ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
conn.commit()
print("created", flush=True)

MASK = (1 << 64) - 1
state = 0x9E3779B97F4A7C15
buf = []
with cur.copy("COPY perf FROM STDIN") as copy:
    for i in range(nrows):
        state = (state * 6364136223846793005 + 1442695040888963407) & MASK
        r = state >> 33
        sec = (i // 1_000_000) % 60
        us = i % 1_000_000
        ts = f"2026-01-05 09:30:{sec:02d}.{us:06d}"
        # Monotonic in time: CLUSTER BY (sym) keeps ts globally sorted.
        sym = f"S{min(49, i * 50 // nrows):03d}"
        px = (r % 10000) / 100.0
        qty = ((r >> 17) % 1000) + 1
        buf.append((ts, sym, px, qty))
        if len(buf) >= 50000:
            for row in buf:
                copy.write_row(row)
            buf.clear()
        if (i + 1) % 2_000_000 == 0:
            print(f"generated {i+1}", flush=True)
    for row in buf:
        copy.write_row(row)
conn.commit()
print(f"copy done in {time.time()-t0:.1f}s", flush=True)

if mode != "mem":
    t1 = time.time()
    cur.execute("SEAL TABLE perf")
    conn.commit()
    print(f"sealed in {time.time()-t1:.1f}s; total {time.time()-t0:.1f}s", flush=True)
else:
    print(f"mem table ready in {time.time()-t0:.1f}s", flush=True)
cur.execute("SELECT count(*) FROM perf")
print("count:", cur.fetchone()[0], flush=True)
conn.close()
