#!/usr/bin/env python3
"""review-cc3 speed A/B on the laptop (release, /dev/shm, port 23840).

argv: <A=main> <B=fix> <rounds> <start> <jsonl-out> [--control]

Per binary: fresh data dir; every timed workload runs at least 5 s (except
the two fixed-count workloads insert50k/copy1m, whose count is exact).
Records statements/s, rows/s and the exact count n for every workload.

Workloads:
  insert, insert50k(fixed), multirow, executemany, copy, copy1m(fixed),
  tx1000pk, txupdate, pointsel, pointsel_ext, sampleby, sampleby_sym,
  sampleby_fill, groupby_sym, orderby_sym, distinct_sym, window_part,
  latest_on, asof_sym, scan_hot, scan_cold, inblock.

Rounds alternate order; --control measures A twice (identical-binary control).
Load < 2 is checked before EVERY measure. Append one JSON line per measure.
"""
import json, os, shutil, subprocess, sys, time

PORT = 23840
BASE = "/dev/shm/cc3-speed"
A, B = sys.argv[1], sys.argv[2]
ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 1
START = int(sys.argv[4]) if len(sys.argv) > 4 else 0
OUT = sys.argv[5] if len(sys.argv) > 5 else "/dev/shm/cc3-speed-results.jsonl"
CONTROL = "--control" in sys.argv
MIN = 5.0

WORKLOADS = (
    "insert", "insert50k", "multirow", "executemany", "copy", "copy1m",
    "tx1000pk", "txupdate", "pointsel", "pointsel_ext", "sampleby",
    "sampleby_sym", "sampleby_fill", "groupby_sym", "orderby_sym",
    "distinct_sym", "window_part", "latest_on", "asof_sym",
    "scan_hot", "scan_cold", "inblock",
)


def start(binary, datadir):
    import psycopg
    os.makedirs(datadir, exist_ok=True)
    log = open(datadir + ".log", "w")
    p = subprocess.Popen([binary, "--data-dir", datadir, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--user", "esuyo", "--max-connections", "20"],
                         stdout=log, stderr=subprocess.STDOUT)
    end = time.time() + 60
    while time.time() < end:
        if p.poll() is not None:
            raise SystemExit(f"server exited {p.returncode}; see {datadir}.log")
        try:
            psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo "
                            f"connect_timeout=2", autocommit=True).close()
            return p
        except Exception:
            time.sleep(0.2)
    raise SystemExit("server never listened")


def rate(out, key, stmts, rows, el):
    out[key] = {"stmts": stmts / el, "rows": rows / el, "n": stmts, "rows_n": rows,
                "sec": el}


def measure(binary, tag, rnd):
    import psycopg
    dd = f"{BASE}-{tag}-{rnd}"
    shutil.rmtree(dd, ignore_errors=True)
    p = start(binary, dd)
    out = {}
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo",
                             autocommit=True) as c:
            c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', %s, %s, %s)",
                          (f"S{n % 997}", float(n % 1000), n % 100000)); n += 1
            rate(out, "insert", n, n, time.time() - t0)

            # fixed-count single inserts (50k)
            c.execute("CREATE TABLE f (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            t0 = time.time()
            for i in range(50000):
                c.execute("INSERT INTO f VALUES ('2026-12-11 10:00:00', %s, %s, %s)",
                          (f"F{i % 997}", float(i), i))
            rate(out, "insert50k", 50000, 50000, time.time() - t0)
            c.execute("DROP TABLE f")

            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                vals = ",".join(["('2026-12-11 11:00:00',%s,%s,%s)"] * 50)
                c.execute(f"INSERT INTO t VALUES {vals}",
                          [x for i in range(50) for x in (f"M{(n+i)%997}", float(i), n+i)])
                n += 50
            rate(out, "multirow", n // 50, n, time.time() - t0)

            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                batch = [("2026-12-13 10:00:00", f"E{(n+i)%997}", float(i), n+i) for i in range(200)]
                with c.cursor() as cur:
                    cur.executemany("INSERT INTO t VALUES (%s,%s,%s,%s)", batch)
                n += 200
            rate(out, "executemany", n // 200, n, time.time() - t0)

            rows = [(f"2026-12-12 10:{i%60:02d}:{(i*7)%60:02d}", f"C{i%997}", float(i), i)
                    for i in range(1000)]
            nr = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                with c.cursor().copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
                    for r in rows: cp.write_row(r)
                nr += 1000
            rate(out, "copy", nr // 1000, nr, time.time() - t0)

            # fixed-count COPY 1M rows (1000-row blocks)
            c.execute("CREATE TABLE c1m (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            crows = [(f"2026-12-12 11:{i%60:02d}:{(i*7)%60:02d}", f"D{i%997}", float(i), i)
                     for i in range(1000)]
            t0 = time.time()
            for k in range(1000):
                with c.cursor().copy("COPY c1m (ts, sym, px, qty) FROM STDIN") as cp:
                    for r in crows: cp.write_row(r)
            rate(out, "copy1m", 1000, 1000000, time.time() - t0)
            c.execute("DROP TABLE c1m")

            c.execute("CREATE TABLE k (sym SYMBOL PRIMARY KEY, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                vals = ",".join(["(%s,%s,%s)"] * 1000)
                params = [x for i in range(1000)
                          for x in (f"K{n+i}", "2026-12-11 12:00:00", n+i)]
                with c.transaction():
                    c.execute(f"INSERT INTO k VALUES {vals}", params)
                n += 1000
            rate(out, "tx1000pk", n // 1000, n, time.time() - t0)

            c.execute("CREATE TABLE u (id LONG PRIMARY KEY, sym SYMBOL, qty LONG)")
            c.execute("CREATE UNIQUE INDEX u_sym_uq ON u (sym)")
            c.execute("INSERT INTO u VALUES (0, 'U0', 0)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                with c.transaction():
                    c.execute("UPDATE u SET sym=%s WHERE id=0", (f"U{n+1}",))
                n += 1
            rate(out, "txupdate", n, n, time.time() - t0)

            c.execute("INSERT INTO k VALUES ('POINT', '2026-12-11 12:00:00', 1)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("SELECT qty FROM k WHERE sym = 'POINT'").fetchone(); n += 1
            rate(out, "pointsel", n, n, time.time() - t0)
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("SELECT qty FROM k WHERE sym = %s", ("POINT",), prepare=True).fetchone(); n += 1
            rate(out, "pointsel_ext", n, n, time.time() - t0)

            # SAMPLE BY over the big table (the author's regression, needs ~6 ops/5s)
            t0 = time.time(); n = 0
            while time.time() - t0 < 10.0:
                c.execute("SELECT sym, count(*) FROM t SAMPLE BY 1h ORDER BY 1").fetchall(); n += 1
            rate(out, "sampleby", n, n, time.time() - t0)

            # smaller dedicated symbol table for the other read paths
            c.execute("CREATE TABLE s (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            with c.cursor().copy("COPY s (ts, sym, px, qty) FROM STDIN") as cp:
                for i in range(20000):
                    cp.write_row((f"2026-12-14 10:{i%60:02d}:{(i*7)%60:02d}",
                                  f"S{i%500}", float(i), i))
            c.execute("CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)")
            with c.cursor().copy("COPY q (ts, sym, bid) FROM STDIN") as cp:
                for i in range(2000):
                    cp.write_row((f"2026-12-14 10:{i%60:02d}:{(i*7)%60:02d}",
                                  f"S{i%500}", float(i)))

            queries = {
                "sampleby_sym": "SELECT ts, sym, sum(px) FROM s SAMPLE BY 1h ORDER BY ts, sym",
                "sampleby_fill": "SELECT ts, count(*) FROM s SAMPLE BY 1h FILL(NULL) ORDER BY ts",
                "groupby_sym": "SELECT sym, count(*), sum(qty) FROM s GROUP BY sym",
                "orderby_sym": "SELECT sym, qty FROM s ORDER BY sym LIMIT 1000",
                "distinct_sym": "SELECT DISTINCT sym FROM s",
                "window_part": "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM s",
                "latest_on": "SELECT sym, ts, px FROM s LATEST ON ts PARTITION BY sym",
                "asof_sym": "SELECT count(*) FROM s ASOF JOIN q ON (s.sym = q.sym)",
            }
            for key, sql in queries.items():
                n = 0; t0 = time.time()
                while time.time() - t0 < MIN:
                    c.execute(sql).fetchall(); n += 1
                rate(out, key, n, n, time.time() - t0)

            c.execute("CREATE TABLE z (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
            c.execute("INSERT INTO z VALUES ('2026-12-14 10:00:00','ZA',1.0,1)")
            with c.cursor().copy("COPY z (ts, sym, px, qty) FROM STDIN") as cp:
                for i in range(20000):
                    cp.write_row((f"2026-12-14 10:{i%60:02d}:{(i*7)%60:02d}",
                                  f"Z{i%997}", float(i), i))
            c.execute("INSERT INTO z VALUES ('2026-12-15 10:00:00','ZOPEN',1.0,1)")
            c.execute("SEAL TABLE z")
            c.execute("VACUUM TABLE z FOR DATE '2026-12-14'")
            c.execute("COMPRESS TABLE z FOR DATE '2026-12-14'")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("SELECT count(*), sum(qty) FROM z").fetchone(); n += 1
            rate(out, "scan_hot", n, n, time.time() - t0)

            dsn = f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo"
            ca = psycopg.connect(dsn, autocommit=True)
            cb = psycopg.connect(dsn, autocommit=True)
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                ca.execute("BEGIN")
                cb.execute("INSERT INTO s VALUES (%s, %s, %s, %s)",
                           (f"2026-12-14 11:00:00", f"IB{n}", 1.0, 1000000 + n))
                ca.execute("SELECT qty FROM s WHERE sym = %s", (f"IB{n}",)).fetchall()
                ca.execute("SELECT sym, count(*) FROM s GROUP BY sym").fetchall()
                ca.execute("SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM s").fetchall()
                ca.execute("ROLLBACK")
                n += 1
            rate(out, "inblock", n, n, time.time() - t0)
            ca.close(); cb.close()
        p.terminate(); p.wait(timeout=20)
        p2 = start(binary, dd)
        try:
            with psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo",
                                 autocommit=True) as c2:
                n = 0; t0 = time.time()
                while time.time() - t0 < MIN:
                    c2.execute("SELECT count(*), sum(qty) FROM z").fetchone(); n += 1
                rate(out, "scan_cold", n, n, time.time() - t0)
        finally:
            p2.terminate()
            try: p2.wait(timeout=20)
            except Exception: p2.kill()
    finally:
        if p.poll() is None:
            p.terminate()
            try: p.wait(timeout=20)
            except Exception: p.kill()
        shutil.rmtree(dd, ignore_errors=True)
        try: os.remove(dd + ".log")
        except OSError: pass
    return out


def wait_quiet():
    deadline = time.time() + 900
    while time.time() < deadline:
        up = float(os.popen("uptime").read().split("load average: ")[1].split(",")[0])
        if up < 2.0:
            return up
        time.sleep(20)
    raise SystemExit("LOAD_NEVER_QUIET")


def emit(tag, rnd, load, res):
    rec = {"tag": tag, "round": rnd, "load": load, "workloads": res}
    with open(OUT, "a") as fh:
        fh.write(json.dumps(rec) + "\n")
    print(f"round {rnd} {tag} load={load:.2f}: " +
          " ".join(f"{w}={res[w]['stmts']:.2f}st" for w in WORKLOADS), flush=True)


if CONTROL:
    for i in range(2):
        load = wait_quiet()
        emit("control", 90 + i, load, measure(A, "mainctl", 90 + i))
    sys.exit(0)

for rnd in range(START, START + ROUNDS):
    order = [("main", A), ("fix", B)] if rnd % 2 == 0 else [("fix", B), ("main", A)]
    for tag, binary in order:
        load = wait_quiet()
        emit(tag, rnd, load, measure(binary, tag, rnd))
print("DONE", flush=True)
