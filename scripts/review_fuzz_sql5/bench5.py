#!/usr/bin/env python3
"""Round-5 timing harness (adapted from review_fuzz_sql4/bench4.py).

Shapes and SQL are identical to bench4.py. The difference is setup:
bench4 loads fresh :memory: tables per binary run (the 100M-row
Python generation dominates wall-clock). bench5 loads the tables
once into an on-disk data dir (`setup` mode); each timed run starts
the binary on a fresh copy of that data dir (`time` mode), so both
binaries read byte-identical data files. The copyt table used by
the two mutating shapes (insert100k, copy5m) is dropped/recreated
at the start of every timed run.

Usage:
  bench5.py setup <bin> <port> <datadir>
  bench5.py time  <bin> <port> <tag>   (env BENCH_DATA_DIR = pristine copy)
"""
import sys, time, subprocess, datetime, os
import psycopg

MODE, BIN, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
TAG = sys.argv[4] if len(sys.argv) > 4 else "x"
DATADIR = sys.argv[5] if len(sys.argv) > 5 else os.environ["BENCH_DATA_DIR"]
_BASE = datetime.datetime(2026, 1, 1)


def ts(i, mult=1_000_000):
    return (_BASE + datetime.timedelta(microseconds=i * mult)).strftime(
        "%Y-%m-%d %H:%M:%S.%f"
    )


logpath = f"/dev/shm/b5-{TAG}.log"
log = open(logpath, "ab")
proc = subprocess.Popen(
    [BIN, "--data-dir", DATADIR, "--listen", f"127.0.0.1:{PORT}",
     "--auth", "trust", "--user", "esuyo"],
    stdout=log, stderr=log, stdin=subprocess.DEVNULL,
)


def out(s):
    print(s, flush=True)


try:
    c = None
    for _ in range(300):
        try:
            c = psycopg.connect(
                f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo",
                autocommit=True, connect_timeout=2,
            )
            c.cursor().execute("SELECT 1")
            break
        except Exception:
            time.sleep(0.2)
    if c is None:
        raise RuntimeError("server not ready")
    cur = c.cursor()

    def bulk(name, ddl, gen):
        cur.execute(ddl)
        with cur.copy(f"COPY {name} FROM STDIN") as cp:
            chunk = []
            for row in gen:
                chunk.append("\t".join(map(str, row)) + "\n")
                if len(chunk) >= 500000:
                    cp.write("".join(chunk).encode())
                    chunk = []
            if chunk:
                cp.write("".join(chunk).encode())

    if MODE == "setup":
        t0 = time.perf_counter()
        bulk("b1", "CREATE TABLE b1(id int, s text, v float8)",
             ((i, ("abc%06d" % i) if i % 100 == 0 else ("row%06d" % i), i * 1.5)
              for i in range(1, 1000001)))
        bulk("b5", "CREATE TABLE b5(id int, v float8)",
             ((i, i * 1.5) for i in range(1, 5000001)))
        bulk("big50", "CREATE TABLE big50(id bigint, v float8)",
             ((i, i % 1000) for i in range(1, 50000001)))
        bulk("gf", "CREATE TABLE gf(id int, v float8)",
             ((i, i % 1000) for i in range(1, 1000001)))
        bulk("sb", "CREATE TABLE sb(ts timestamp, v float8)",
             ((ts(i), i % 1000) for i in range(1, 1000001)))
        bulk("tr", "CREATE TABLE tr(sym symbol, ts timestamp, px float8, qty long)",
             (("S%03d" % (i % 50), ts(i), (i % 10000) / 100.0, i % 1000)
              for i in range(1, 1000001)))
        bulk("q", "CREATE TABLE q(sym symbol, ts timestamp, px float8)",
             (("S%03d" % (i % 50), ts(i * 10), (i % 10000) / 100.0)
              for i in range(1, 100001)))
        bulk("f100", "CREATE TABLE f100(id bigint, v float8)",
             ((i, (i % 100000) / 7.0) for i in range(1, 100000001)))
        cur.execute("CREATE TABLE copyt(id int, v float8)")
        out(f"SETUP_DONE {TAG} {time.perf_counter()-t0:.1f}s")
    else:
        # Mutating shapes start from an empty copyt every run.
        cur.execute("DROP TABLE IF EXISTS copyt")
        cur.execute("CREATE TABLE copyt(id int, v float8)")
        buf = "".join(f"{i}\t{i*1.5}\n" for i in range(1, 5000001)).encode()

        def timed(name, fn):
            t = time.perf_counter()
            r = fn()
            dt = time.perf_counter() - t
            out(f"WORKLOAD {TAG} {name} {dt:.4f} {r}")

        timed("like_scan", lambda: (cur.execute("SELECT count(*) FROM b1 WHERE s LIKE '%abc%'"), cur.fetchone()[0]))

        def inserts():
            for i in range(100000):
                cur.execute("INSERT INTO copyt VALUES (%s,%s)", (i, i * 1.5))
            return 100000

        timed("insert100k", inserts)
        timed("agg5m", lambda: (cur.execute("SELECT count(*),sum(v),avg(v) FROM b5"), cur.fetchone()))
        def copy5m():
            with cur.copy("COPY copyt FROM STDIN") as cp:
                cp.write(buf)
            return 5000000

        timed("copy5m", copy5m)
        timed("window", lambda: (cur.execute("SELECT id,avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) FROM b1 ORDER BY id LIMIT 200000"), len(cur.fetchall())))
        timed("window2", lambda: (cur.execute("SELECT id,sum(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM b1 ORDER BY id LIMIT 200000"), len(cur.fetchall())))
        timed("agg50m", lambda: (cur.execute("SELECT sum(v),avg(v),min(v),max(v) FROM big50"), cur.fetchone()))
        timed("groupby_float", lambda: (cur.execute("SELECT v,count(*) FROM gf GROUP BY v ORDER BY v"), len(cur.fetchall())))
        timed("sampleby", lambda: (cur.execute("SELECT ts,sum(v) FROM sb SAMPLE BY 1h ORDER BY ts"), len(cur.fetchall())))
        timed("asof", lambda: (cur.execute("SELECT count(*) FROM tr ASOF JOIN q ON (tr.sym=q.sym)"), cur.fetchone()[0]))
        timed("lateston", lambda: (cur.execute("SELECT sym,ts,px FROM tr LATEST ON ts PARTITION BY sym"), len(cur.fetchall())))
        timed("orderby_float", lambda: (cur.execute("SELECT id FROM gf ORDER BY v LIMIT 10"), len(cur.fetchall())))
        timed("filter100m", lambda: (cur.execute("SELECT count(*) FROM f100 WHERE v > 500.0"), cur.fetchone()[0]))
        timed("countpred", lambda: (cur.execute("SELECT count(*) FROM big50 WHERE v > 500 AND v < 999"), cur.fetchone()[0]))
        timed("floatjoin", lambda: (cur.execute("SELECT count(*) FROM gf a JOIN b5 b ON a.v=b.v"), cur.fetchone()[0]))
    c.close()
finally:
    try:
        proc.terminate()
        proc.wait(timeout=15)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
    log.close()
