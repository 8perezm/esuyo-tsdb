#!/usr/bin/env python3
"""Round-5 speed probes against an already-started server.

Usage: bench5.py <setup|time> <port> <workload>
Workloads: insert100k copy5m agg100m groupby10m orderby50m
`setup` builds the tables (untimed); `time` prints one elapsed number and the
SQLSTATE codes seen, so a new 53200 cannot hide on an aggregate.
"""
import sys
import time
import psycopg

ROLE, PORT, WORK = sys.argv[1], int(sys.argv[2]), sys.argv[3]
DSN = f"host=127.0.0.1 port={PORT} dbname=postgres user=esuyo"
conn = psycopg.connect(DSN, autocommit=True, connect_timeout=10)
cur = conn.cursor()

if ROLE == "setup":
    cur.execute("CREATE TABLE IF NOT EXISTS b5ins (ts TIMESTAMP, x LONG)")
    cur.execute("CREATE TABLE IF NOT EXISTS b5copy (ts TIMESTAMP, x LONG)")
    cur.execute("CREATE TABLE IF NOT EXISTS b5big (id BIGINT, v BIGINT)")
    cur.execute("CREATE TABLE IF NOT EXISTS b5g (id BIGINT, v BIGINT)")
    cur.execute("CREATE TABLE IF NOT EXISTS b5o (id BIGINT, v BIGINT)")
    if WORK in ("insert100k", "all"):
        pass
    if WORK in ("copy5m", "all"):
        pass
    if WORK in ("agg100m", "all"):
        t0 = time.perf_counter()
        with cur.copy("COPY b5big FROM STDIN") as cp:
            chunk = []
            for i in range(100_000_000):
                chunk.append(f"2026-01-01\t{i % 1000}\n")
                if len(chunk) == 200000:
                    cp.write("".join(chunk)); chunk = []
            if chunk:
                cp.write("".join(chunk))
        print(f"SETUP copy-100m {time.perf_counter()-t0:.1f}s", flush=True)
    if WORK in ("groupby10m", "all"):
        t0 = time.perf_counter()
        with cur.copy("COPY b5g FROM STDIN") as cp:
            chunk = []
            for i in range(10_000_000):
                chunk.append(f"{i}\t{i % 10000000}\n")
                if len(chunk) == 200000:
                    cp.write("".join(chunk)); chunk = []
            if chunk:
                cp.write("".join(chunk))
        print(f"SETUP copy-10m {time.perf_counter()-t0:.1f}s", flush=True)
    if WORK in ("orderby50m", "all"):
        t0 = time.perf_counter()
        with cur.copy("COPY b5o FROM STDIN") as cp:
            chunk = []
            for i in range(50_000_000):
                chunk.append(f"{i}\t{i % 1000}\n")
                if len(chunk) == 200000:
                    cp.write("".join(chunk)); chunk = []
            if chunk:
                cp.write("".join(chunk))
        print(f"SETUP copy-50m {time.perf_counter()-t0:.1f}s", flush=True)
else:
    t0 = time.perf_counter()
    codes = []
    n = 0
    try:
        if WORK == "insert100k":
            for i in range(100000):
                cur.execute("INSERT INTO b5ins VALUES ('2026-01-01 10:00:00', %s)", (i,))
            n = 100000
        elif WORK == "copy5m":
            with cur.copy("COPY b5copy FROM STDIN") as cp:
                chunk = []
                for i in range(5000000):
                    chunk.append(f"2026-01-01\t{i}\n")
                    if len(chunk) == 200000:
                        cp.write("".join(chunk)); chunk = []
                if chunk:
                    cp.write("".join(chunk))
            n = 5000000
        elif WORK == "agg100m":
            cur.execute("SELECT count(*),sum(v),avg(v),min(v),max(v) FROM b5big")
            n = cur.fetchone()[0]
        elif WORK == "groupby10m":
            cur.execute("SELECT v,count(*) FROM b5g GROUP BY v ORDER BY v")
            n = len(cur.fetchall())
        elif WORK == "orderby50m":
            cur.execute("SELECT id FROM b5o ORDER BY v LIMIT 10")
            n = len(cur.fetchall())
        else:
            raise SystemExit("unknown workload")
    except Exception as exc:
        codes.append("EXC:" + repr(exc)[:200])
    print(f"TIME {WORK} {time.perf_counter()-t0:.4f} n={n} codes={codes}", flush=True)
conn.close()
