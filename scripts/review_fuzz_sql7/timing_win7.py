#!/usr/bin/env python3
"""Window / GROUP BY float timing, reduced TSV set.

Usage: timing_win7.py <bin> <port> <tag> [shape ...]
Prints WORKLOAD <tag> <shape> median=<s> min=<s> reps=<n>.
"""
import os, statistics, subprocess, sys, time
import psycopg

BIN, PORT, TAG = sys.argv[1], int(sys.argv[2]), sys.argv[3]
SHAPES = set(sys.argv[4:]) if len(sys.argv) > 4 else None
log = open("/dev/shm/t7-%s.log" % TAG, "ab")
proc = subprocess.Popen([BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:%d" % PORT,
                         "--auth", "trust", "--user", "esuyo"],
                        stdout=log, stderr=log, stdin=subprocess.DEVNULL)
try:
    c = None
    for _ in range(300):
        try:
            c = psycopg.connect("host=127.0.0.1 port=%d dbname=esuyo user=esuyo" % PORT,
                                autocommit=True, connect_timeout=2)
            c.cursor().execute("SELECT 1")
            break
        except Exception:
            time.sleep(0.2)
    if c is None:
        raise RuntimeError("server not ready")
    cur = c.cursor()

    def load(name, ddl):
        cur.execute(ddl)
        with cur.copy("COPY %s FROM STDIN" % name) as cp, open("/dev/shm/t6-%s.tsv" % name, "rb") as fh:
            while True:
                chunk = fh.read(1 << 24)
                if not chunk: break
                cp.write(chunk)

    load("b1", "CREATE TABLE b1(id int, s text, v float8)")
    load("b5", "CREATE TABLE b5(id int, v float8)")
    load("gf", "CREATE TABLE gf(id int, v float8)")

    ALL = [
        ("window", "SELECT id,avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) FROM b1 ORDER BY id LIMIT 200000", 9),
        ("window2", "SELECT id,sum(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM b1 ORDER BY id LIMIT 200000", 9),
        ("groupby_float", "SELECT v,count(*) FROM gf GROUP BY v ORDER BY v", 9),
        ("orderby_float", "SELECT id FROM gf ORDER BY v LIMIT 10", 9),
        ("agg5m", "SELECT count(*),sum(v),avg(v) FROM b5", 9),
    ]
    for name, sql, reps in ALL:
        if SHAPES and name not in SHAPES:
            continue
        cur.execute(sql); cur.fetchall()
        samples = []
        for _ in range(reps):
            t = time.perf_counter(); cur.execute(sql); rows = cur.fetchall()
            samples.append(time.perf_counter() - t)
        print("WORKLOAD %s %s median=%.4f min=%.4f reps=%d rows=%d" %
              (TAG, name, statistics.median(samples), min(samples), reps, len(rows)), flush=True)
    c.close()
finally:
    try:
        proc.terminate(); proc.wait(timeout=15)
    except Exception:
        try: proc.kill()
        except Exception: pass
    log.close()
print("DONE %s" % TAG, flush=True)
