#!/usr/bin/env python3
"""Start one esuyo binary, run 4 timed workloads, stop it. Wrapped by quiet."""
import sys, time, subprocess
import psycopg

binpath, datadir, port, tag = sys.argv[1:5]
port = int(port)
log = open(f"/dev/shm/bench-{tag}.log", "ab")
proc = subprocess.Popen([binpath, "--data-dir", datadir, "--listen", f"127.0.0.1:{port}",
                         "--auth", "trust", "--user", "esuyo"],
                        stdout=log, stderr=log, stdin=subprocess.DEVNULL)
dsn = f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo"
try:
    c = None
    for _ in range(150):
        try:
            c = psycopg.connect(dsn, autocommit=True, connect_timeout=2)
            cur = c.cursor(); cur.execute("SELECT 1"); break
        except Exception:
            time.sleep(0.2)
    if c is None: raise RuntimeError("server not ready")
    cur = c.cursor()
    def load(name, nrows):
        cur.execute(f"DROP TABLE IF EXISTS {name}")
        cur.execute(f"CREATE TABLE {name} (id int, s text, v double precision)")
        for start in range(1, nrows + 1, 100000):
            end = min(start + 99999, nrows)
            cur.execute(f"INSERT INTO {name} SELECT g.i, md5(g.i::text), g.i::float8 "
                        f"FROM generate_series({start},{end}) AS g(i)")
    load("b1", 1000000)
    load("b5", 5000000)
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins (id int, v double precision)")
    def timed(name, fn):
        t = time.perf_counter(); fn(); dt = time.perf_counter() - t
        print(f"WORKLOAD {tag} {name} {dt:.4f}", flush=True)
    timed("like_scan", lambda: (cur.execute("SELECT count(*) FROM b1 WHERE s LIKE '%abc%'"), cur.fetchall()))
    def inserts():
        for i in range(100000):
            cur.execute("INSERT INTO ins VALUES (%s, %s)", (i, i * 1.5))
    timed("insert100k", inserts)
    timed("agg5m", lambda: (cur.execute("SELECT count(*), sum(v), avg(v) FROM b5"), cur.fetchall()))
    timed("window", lambda: (cur.execute("SELECT id, avg(v) OVER (ORDER BY id ROWS BETWEEN "
              "10 PRECEDING AND CURRENT ROW) FROM b1 ORDER BY id LIMIT 200000"), cur.fetchall()))
    c.close()
finally:
    proc.terminate()
    try: proc.wait(timeout=10)
    except Exception: proc.kill()
    log.close()
