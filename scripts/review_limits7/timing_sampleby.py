#!/usr/bin/env python3
import sys, time
import psycopg
DSN, LABEL = sys.argv[1], sys.argv[2]
c = psycopg.connect(DSN, autocommit=True); cur = c.cursor()
cur.execute("DROP TABLE IF EXISTS ts_sample")
cur.execute("CREATE TABLE ts_sample (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
t = time.time()
with cur.copy("COPY ts_sample FROM STDIN") as cp:
    buf = []
    for i in range(1000000):
        buf.append(f"2026-01-01 {i//3600//60%24:02d}:{(i//3600)%60:02d}:{i%60:02d}\tS\t{i}.5\n")
        if len(buf) == 20000:
            cp.write("".join(buf)); buf = []
    if buf: cp.write("".join(buf))
print(f"{LABEL} sampleby_setup_copy_1m: {time.time()-t:.3f}s")
t = time.time()
cur.execute("SELECT ts, avg(px) FROM ts_sample SAMPLE BY 1h")
rows = cur.fetchall()
print(f"{LABEL} sampleby_1m: {time.time()-t:.3f}s groups={len(rows)}")
c.close()
print("DONE_SAMPLEBY", LABEL)
