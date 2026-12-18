#!/usr/bin/env python3
"""compress4 speed A/B (release, laptop, data in /dev/shm, port 23540).

argv: <A=main> <B=fix> <rounds> <start> <jsonl-out> [--control]
Workloads (5 s each): insert, multirow, executemany, copy, tx1000pk,
txupdate, pointsel (simple), pointsel_ext (prepared/extended), sampleby,
scan_hot, scan_cold, inblock (BEGIN + own staged insert + peer-session
post-BEGIN commit + in-block reads WHERE/GROUP BY/WINDOW, ROLLBACK).
Each measure records statements/s and rows/s. Rounds alternate order.
--control: measure A twice back-to-back (identical-binary control pair).
Append one JSON line per measure to <jsonl-out>. Load < 2 gated per run.
"""
import json, os, shutil, subprocess, sys, time
PORT = 23540
BASE = "/dev/shm/c4-speed"
A, B = sys.argv[1], sys.argv[2]
ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 1
START = int(sys.argv[4]) if len(sys.argv) > 4 else 0
OUT = sys.argv[5] if len(sys.argv) > 5 else "/dev/shm/c4-speed-results.jsonl"
CONTROL = "--control" in sys.argv
MIN = 5.0
WORKLOADS = ("insert", "multirow", "executemany", "copy", "tx1000pk", "txupdate",
             "pointsel", "pointsel_ext", "sampleby", "scan_hot", "scan_cold", "inblock")


def start(binary, datadir):
    os.makedirs(datadir, exist_ok=True)
    log = open(datadir + ".log", "w")
    p = subprocess.Popen([binary, "--data-dir", datadir, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--user", "esuyo", "--max-connections", "20"],
                         stdout=log, stderr=subprocess.STDOUT)
    import psycopg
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
            el = time.time() - t0
            out["insert"] = {"stmts": n / el, "rows": n / el, "n": n}
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                vals = ",".join(["('2026-12-11 11:00:00',%s,%s,%s)"] * 50)
                c.execute(f"INSERT INTO t VALUES {vals}",
                          [x for i in range(50) for x in (f"M{(n+i)%997}", float(i), n+i)])
                n += 50
            el = time.time() - t0
            out["multirow"] = {"stmts": (n // 50) / el, "rows": n / el, "n": n}
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                batch = [("2026-12-13 10:00:00", f"E{(n+i)%997}", float(i), n+i) for i in range(200)]
                with c.cursor() as cur:
                    cur.executemany("INSERT INTO t VALUES (%s,%s,%s,%s)", batch)
                n += 200
            el = time.time() - t0
            out["executemany"] = {"stmts": (n // 200) / el, "rows": n / el, "n": n}
            rows = [(f"2026-12-12 10:{i%60:02d}:{(i*7)%60:02d}", f"C{i%997}", float(i), i)
                    for i in range(1000)]
            nr = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                with c.cursor().copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
                    for r in rows: cp.write_row(r)
                nr += 1000
            el = time.time() - t0
            out["copy"] = {"stmts": (nr // 1000) / el, "rows": nr / el, "n": nr}
            c.execute("CREATE TABLE k (sym SYMBOL PRIMARY KEY, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                vals = ",".join(["(%s,%s,%s)"] * 1000)
                params = [x for i in range(1000)
                          for x in (f"K{n+i}", "2026-12-11 12:00:00", n+i)]
                with c.transaction():
                    c.execute(f"INSERT INTO k VALUES {vals}", params)
                n += 1000
            el = time.time() - t0
            out["tx1000pk"] = {"stmts": (n // 1000) / el, "rows": n / el, "n": n}
            c.execute("CREATE TABLE u (id LONG PRIMARY KEY, sym SYMBOL, qty LONG)")
            c.execute("CREATE UNIQUE INDEX u_sym_uq ON u (sym)")
            c.execute("INSERT INTO u VALUES (0, 'U0', 0)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                with c.transaction():
                    c.execute("UPDATE u SET sym=%s WHERE id=0", (f"U{n+1}",))
                n += 1
            el = time.time() - t0
            out["txupdate"] = {"stmts": n / el, "rows": n / el, "n": n}
            c.execute("INSERT INTO k VALUES ('POINT', '2026-12-11 12:00:00', 1)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("SELECT qty FROM k WHERE sym = 'POINT'").fetchone(); n += 1
            el = time.time() - t0
            out["pointsel"] = {"stmts": n / el, "rows": n / el, "n": n}
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("SELECT qty FROM k WHERE sym = %s", ("POINT",), prepare=True).fetchone(); n += 1
            el = time.time() - t0
            out["pointsel_ext"] = {"stmts": n / el, "rows": n / el, "n": n}
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("SELECT sym, count(*) FROM t SAMPLE BY 1h ORDER BY 1").fetchall(); n += 1
            el = time.time() - t0
            out["sampleby"] = {"stmts": n / el, "rows": n / el, "n": n}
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
            el = time.time() - t0
            out["scan_hot"] = {"stmts": n / el, "rows": n / el, "n": n}
            # in-block read paths (F4 shape): A stages IA<n>, B commits IB<n>
            # post-BEGIN, A reads (WHERE literal on IB, GROUP BY, WINDOW
            # partition), then ROLLBACK. Dedicated small table `ib`.
            c.execute("CREATE TABLE ib (sym SYMBOL, qty LONG) CLUSTER BY (sym)")
            c.execute("INSERT INTO ib VALUES ('POINT', 1)")
            dsn = f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo"
            ca = psycopg.connect(dsn, autocommit=True)
            cb = psycopg.connect(dsn, autocommit=True)
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                ca.execute("BEGIN")
                ca.execute("INSERT INTO ib VALUES (%s, %s)", (f"IA{n}", n))
                cb.execute("INSERT INTO ib VALUES (%s, %s)", (f"IB{n}", 1000000 + n))
                ca.execute("SELECT qty FROM ib WHERE sym = %s", (f"IB{n}",)).fetchall()
                ca.execute("SELECT sym, count(*) FROM ib GROUP BY sym").fetchall()
                ca.execute("SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM ib").fetchall()
                ca.execute("ROLLBACK")
                n += 1
            el = time.time() - t0
            ca.close(); cb.close()
            out["inblock"] = {"stmts": n / el, "rows": n / el, "n": n}
        p.terminate(); p.wait(timeout=20)
        p2 = start(binary, dd)
        try:
            with psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo",
                                 autocommit=True) as c2:
                n = 0; t0 = time.time()
                while time.time() - t0 < MIN:
                    c2.execute("SELECT count(*), sum(qty) FROM z").fetchone(); n += 1
                el = time.time() - t0
                out["scan_cold"] = {"stmts": n / el, "rows": n / el, "n": n}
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
          " ".join(f"{w}={res[w]['stmts']:.1f}st/{res[w]['rows']:.1f}rw" for w in WORKLOADS), flush=True)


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
