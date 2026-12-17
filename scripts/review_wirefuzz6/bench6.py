#!/usr/bin/env python3
"""Round-6 speed probe against an already-started server.

Usage: bench6.py <setup|time> <port> <insert100k|copy5m>
"""
import sys
import time
import psycopg

ROLE, PORT, WORK = sys.argv[1], int(sys.argv[2]), sys.argv[3]
DSN = f"host=127.0.0.1 port={PORT} dbname=postgres user=esuyo"
conn = psycopg.connect(DSN, autocommit=True, connect_timeout=10)
cur = conn.cursor()

if ROLE == "setup":
    cur.execute("DROP TABLE IF EXISTS b6ins")
    cur.execute("DROP TABLE IF EXISTS b6copy")
    cur.execute("CREATE TABLE b6ins (ts TIMESTAMP, x LONG)")
    cur.execute("CREATE TABLE b6copy (ts TIMESTAMP, x LONG)")
else:
    t0 = time.perf_counter()
    codes = []
    n = 0
    try:
        if WORK == "insert100k":
            for i in range(100000):
                cur.execute("INSERT INTO b6ins VALUES ('2026-01-01 10:00:00', %s)", (i,))
            n = 100000
        elif WORK == "copy5m":
            with cur.copy("COPY b6copy FROM STDIN") as cp:
                chunk = []
                for i in range(5000000):
                    chunk.append(f"2026-01-01\t{i}\n")
                    if len(chunk) == 200000:
                        cp.write("".join(chunk))
                        chunk = []
                if chunk:
                    cp.write("".join(chunk))
            n = 5000000
        else:
            raise SystemExit("unknown workload")
    except Exception as exc:
        codes.append("EXC:" + repr(exc)[:200])
    print(f"TIME {WORK} {time.perf_counter()-t0:.4f} n={n} codes={codes}", flush=True)
conn.close()
