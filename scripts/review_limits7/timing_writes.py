#!/usr/bin/env python3
"""Write-path timing: single-row autocommit, wide multi-row, executemany."""
import sys, time
import psycopg

DSN, LABEL = sys.argv[1], sys.argv[2]
conn = psycopg.connect(DSN, autocommit=True)
cur = conn.cursor()
cur.execute("DROP TABLE IF EXISTS tw")
cur.execute("CREATE TABLE tw (id LONG, sym SYMBOL, px DOUBLE)")

t = time.time()
for i in range(100000):
    cur.execute("INSERT INTO tw VALUES (%s,%s,%s)", (i, "A", float(i)))
print(f"{LABEL} single_autocommit_100k: {time.time()-t:.3f}s")

cur.execute("TRUNCATE tw")
ncols = 20
cols = ",".join(f"c{i} DOUBLE" for i in range(ncols))
cur.execute(f"DROP TABLE IF EXISTS twide")
cur.execute(f"CREATE TABLE twide (id LONG, {cols})")
vals = ",".join("(" + str(i) + "," + ",".join(str(i + j) for j in range(ncols)) + ")" for i in range(50000))
t = time.time()
cur.execute("INSERT INTO twide VALUES " + vals)
print(f"{LABEL} multirow_50k_x20: {time.time()-t:.3f}s")

cur.execute("TRUNCATE tw")
rows = [(i, "E", float(i)) for i in range(50000)]
t = time.time()
cur.executemany("INSERT INTO tw VALUES (%s,%s,%s)", rows)
print(f"{LABEL} executemany_50k: {time.time()-t:.3f}s")
conn.close()
print("DONE_WRITES", LABEL)
