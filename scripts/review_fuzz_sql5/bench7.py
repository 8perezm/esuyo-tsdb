#!/usr/bin/env python3
"""Round-5 all-shapes timing: same SQL as review bench4.py, tables
loaded from pre-generated TSVs (gen7.py + awk for f20/w1/gf), each
query timed over repetitions in one server run; median reported.
filter/countpred/agg run over the 20M-row f20 table (bench4 used
100M/50M) - labelled accordingly. Mutating shapes (insert100k,
copy5m) run once on a fresh copyt per binary.

Usage: bench7.py <bin> <port> <tag>
"""
import sys, time, subprocess, statistics
import psycopg

BIN, PORT, TAG = sys.argv[1], int(sys.argv[2]), sys.argv[3]
log = open(f"/dev/shm/b7-{TAG}.log", "ab")
proc = subprocess.Popen([BIN, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{PORT}",
                         "--auth", "trust", "--user", "esuyo"],
                        stdout=log, stderr=log, stdin=subprocess.DEVNULL)
try:
    c = None
    for _ in range(300):
        try:
            c = psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo",
                                autocommit=True, connect_timeout=2)
            c.cursor().execute("SELECT 1")
            break
        except Exception:
            time.sleep(0.2)
    if c is None: raise RuntimeError("server not ready")
    cur = c.cursor()

    def load(name, ddl):
        cur.execute(ddl)
        with cur.copy(f"COPY {name} FROM STDIN") as cp, open(f"/dev/shm/{name}.tsv", "rb") as fh:
            while True:
                chunk = fh.read(1 << 24)
                if not chunk: break
                cp.write(chunk)

    t0 = time.perf_counter()
    load("b1", "CREATE TABLE b1(id int, s text, v float8)")
    load("b5", "CREATE TABLE b5(id int, v float8)")
    load("f20", "CREATE TABLE f20(id bigint, v float8)")
    load("gf", "CREATE TABLE gf(id int, v float8)")
    load("sb", "CREATE TABLE sb(ts timestamp, v float8)")
    load("tr", "CREATE TABLE tr(sym symbol, ts timestamp, px float8, qty long)")
    load("q", "CREATE TABLE q(sym symbol, ts timestamp, px float8)")
    load("w1", "CREATE TABLE w1(id int, v float8)")
    cur.execute("CREATE TABLE copyt(id int, v float8)")
    print(f"LOAD {TAG} {time.perf_counter()-t0:.2f}s", flush=True)

    def timed(name, sql, reps=15):
        cur.execute(sql); cur.fetchall()
        samples = []
        for _ in range(reps):
            t = time.perf_counter(); cur.execute(sql); r = cur.fetchall(); samples.append(time.perf_counter() - t)
        print(f"WORKLOAD {TAG} {name} median={statistics.median(samples):.4f} min={min(samples):.4f} reps={reps} rows={len(r)}", flush=True)

    timed("like_scan", "SELECT count(*) FROM b1 WHERE s LIKE '%abc%'")
    t = time.perf_counter()
    for i in range(100000):
        cur.execute("INSERT INTO copyt VALUES (%s,%s)", (i, i * 1.5))
    print(f"WORKLOAD {TAG} insert100k median={time.perf_counter()-t:.4f} min={time.perf_counter()-t:.4f} reps=1 rows=100000", flush=True)
    timed("agg5m", "SELECT count(*),sum(v),avg(v) FROM b5")
    buf = "".join(f"{i}\t{i*1.5}\n" for i in range(1, 5000001)).encode()
    t = time.perf_counter()
    with cur.copy("COPY copyt FROM STDIN") as cp: cp.write(buf)
    print(f"WORKLOAD {TAG} copy5m median={time.perf_counter()-t:.4f} min={time.perf_counter()-t:.4f} reps=1 rows=5000000", flush=True)
    timed("window", "SELECT id,avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) FROM b1 ORDER BY id LIMIT 200000")
    timed("window2", "SELECT id,sum(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM b1 ORDER BY id LIMIT 200000")
    timed("agg20m", "SELECT sum(v),avg(v),min(v),max(v) FROM f20", reps=9)
    timed("groupby_float", "SELECT v,count(*) FROM gf GROUP BY v ORDER BY v")
    timed("sampleby", "SELECT ts,sum(v) FROM sb SAMPLE BY 1h ORDER BY ts")
    timed("asof", "SELECT count(*) FROM tr ASOF JOIN q ON (tr.sym=q.sym)")
    timed("lateston", "SELECT sym,ts,px FROM tr LATEST ON ts PARTITION BY sym", reps=9)
    timed("orderby_float", "SELECT id FROM gf ORDER BY v LIMIT 10")
    timed("filter20m", "SELECT count(*) FROM f20 WHERE v > 500.0", reps=25)
    timed("countpred20m", "SELECT count(*) FROM f20 WHERE v > 500 AND v < 999", reps=25)
    timed("floatjoin", "SELECT count(*) FROM gf a JOIN b5 b ON a.v=b.v", reps=9)
    c.close()
finally:
    try: proc.terminate(); proc.wait(timeout=10)
    except Exception:
        try: proc.kill()
        except Exception: pass
    log.close()
print(f"DONE {TAG}")
