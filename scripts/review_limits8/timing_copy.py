#!/usr/bin/env python3
"""Bulk timing: COPY 5M rows, scan, SAMPLE BY 1M."""
import sys, time
import psycopg

DSN, LABEL = sys.argv[1], sys.argv[2]
conn = psycopg.connect(DSN, autocommit=True)
cur = conn.cursor()
cur.execute("DROP TABLE IF EXISTS tc")
cur.execute("CREATE TABLE tc (id LONG, sym SYMBOL, px DOUBLE)")
N = 5_000_000
t = time.time()
with cur.copy("COPY tc FROM STDIN") as cp:
    buf = []
    for i in range(N):
        buf.append(f"{i}\tC\t{i}.5\n")
        if len(buf) == 10000:
            cp.write("".join(buf)); buf = []
    if buf:
        cp.write("".join(buf))
print(f"{LABEL} copy_5m: {time.time()-t:.3f}s")

t = time.time()
cur.execute("SELECT count(*) FROM tc")
print(f"{LABEL} scan_count_5m: {time.time()-t:.3f}s rows={cur.fetchone()[0]}")

t = time.time()
cur.execute("SELECT count(*), sum(px) FROM tc WHERE id < 1000000")
print(f"{LABEL} scan_1m_filtered: {time.time()-t:.3f}s rows={cur.fetchone()[0]}")
conn.close()
print("DONE_COPY", LABEL)
