#!/usr/bin/env python3
"""15-shape timing, identical SQL to round-4 bench4.py/bench5.py.

Loads TSVs from /dev/shm into a fresh :memory: server started by this script.
Usage: timing7.py <bin> <port> <tag> [shape ...]
Prints WORKLOAD <tag> <shape> median=<s> min=<s> reps=<n> rows=<n>.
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
                if not chunk:
                    break
                cp.write(chunk)

    t0 = time.perf_counter()
    load("b1", "CREATE TABLE b1(id int, s text, v float8)")
    load("b5", "CREATE TABLE b5(id int, v float8)")
    load("big50", "CREATE TABLE big50(id bigint, v float8)")
    load("gf", "CREATE TABLE gf(id int, v float8)")
    load("sb", "CREATE TABLE sb(ts timestamp, v float8)")
    load("tr", "CREATE TABLE tr(sym symbol, ts timestamp, px float8, qty long)")
    load("q", "CREATE TABLE q(sym symbol, ts timestamp, px float8)")
    load("f100", "CREATE TABLE f100(id bigint, v float8)")
    cur.execute("CREATE TABLE copyt(id int, v float8)")
    print("LOAD %s %.2fs" % (TAG, time.perf_counter() - t0), flush=True)

    ALL = [
        ("like_scan", "SELECT count(*) FROM b1 WHERE s LIKE '%abc%'", 15),
        ("agg5m", "SELECT count(*),sum(v),avg(v) FROM b5", 15),
        ("window", "SELECT id,avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) FROM b1 ORDER BY id LIMIT 200000", 9),
        ("window2", "SELECT id,sum(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM b1 ORDER BY id LIMIT 200000", 9),
        ("agg50m", "SELECT sum(v),avg(v),min(v),max(v) FROM big50", 7),
        ("groupby_float", "SELECT v,count(*) FROM gf GROUP BY v ORDER BY v", 9),
        ("sampleby", "SELECT ts,sum(v) FROM sb SAMPLE BY 1h ORDER BY ts", 9),
        ("asof", "SELECT count(*) FROM tr ASOF JOIN q ON (tr.sym=q.sym)", 7),
        ("lateston", "SELECT sym,ts,px FROM tr LATEST ON ts PARTITION BY sym", 7),
        ("orderby_float", "SELECT id FROM gf ORDER BY v LIMIT 10", 9),
        ("filter100m", "SELECT count(*) FROM f100 WHERE v > 500.0", 15),
        ("countpred", "SELECT count(*) FROM big50 WHERE v > 500 AND v < 999", 9),
        ("floatjoin", "SELECT count(*) FROM gf a JOIN b5 b ON a.v=b.v", 7),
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

    # Mutating shapes: fresh copyt per run, one rep each (round-4 method).
    if not SHAPES or "insert100k" in SHAPES:
        cur.execute("DROP TABLE IF EXISTS copyt")
        cur.execute("CREATE TABLE copyt(id int, v float8)")
        t = time.perf_counter()
        for i in range(100000):
            cur.execute("INSERT INTO copyt VALUES (%s,%s)", (i, i * 1.5))
        dt = time.perf_counter() - t
        print("WORKLOAD %s insert100k median=%.4f min=%.4f reps=1 rows=100000" %
              (TAG, dt, dt), flush=True)
    if not SHAPES or "copy5m" in SHAPES:
        cur.execute("DROP TABLE IF EXISTS copyt")
        cur.execute("CREATE TABLE copyt(id int, v float8)")
        buf = "".join("%d\t%s\n" % (i, repr(i * 1.5)) for i in range(1, 5000001)).encode()
        t = time.perf_counter()
        with cur.copy("COPY copyt FROM STDIN") as cp:
            cp.write(buf)
        dt = time.perf_counter() - t
        print("WORKLOAD %s copy5m median=%.4f min=%.4f reps=1 rows=5000000" %
              (TAG, dt, dt), flush=True)
    c.close()
finally:
    try:
        proc.terminate(); proc.wait(timeout=15)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
    log.close()
print("DONE %s" % TAG, flush=True)
