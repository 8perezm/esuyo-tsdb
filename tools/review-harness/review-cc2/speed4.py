#!/usr/bin/env python3
"""review-cc2 speed A/B (release, laptop, data in /dev/shm).

9 workloads, each >=5 s: single INSERT, multi-row INSERT, executemany, COPY,
tx-1000-rows SYMBOL PK, UPDATE in explicit tx, point SELECT, SAMPLE BY,
scan of a COMPRESSED table (hot + cold).  argv: <A> <B> [rounds] [start]
Under ~/bench/run/quiet; load < 2 at start.  Port 23840.
"""
import os, shutil, subprocess, sys, time, statistics
PORT = 23840
BASE = "/dev/shm/cc2-speed"
A, B = sys.argv[1], sys.argv[2]
ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 7
START = int(sys.argv[4]) if len(sys.argv) > 4 else 0
MIN = 5.0
WORKLOADS = ("insert", "multirow", "executemany", "copy", "tx1000pk", "txupdate",
             "pointsel", "sampleby", "scan_hot", "scan_cold")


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
            out["insert"] = n / (time.time() - t0)
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                vals = ",".join(["('2026-12-11 11:00:00',%s,%s,%s)"] * 50)
                c.execute(f"INSERT INTO t VALUES {vals}",
                          [x for i in range(50) for x in (f"M{(n+i)%997}", float(i), n+i)])
                n += 50
            out["multirow"] = n / (time.time() - t0)
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                batch = [("2026-12-13 10:00:00", f"E{(n+i)%997}", float(i), n+i) for i in range(200)]
                with c.cursor() as cur:
                    cur.executemany("INSERT INTO t VALUES (%s,%s,%s,%s)", batch)
                n += 200
            out["executemany"] = n / (time.time() - t0)
            rows = [(f"2026-12-12 10:{i%60:02d}:{(i*7)%60:02d}", f"C{i%997}", float(i), i)
                    for i in range(1000)]
            nr = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                with c.cursor().copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
                    for r in rows: cp.write_row(r)
                nr += 1000
            out["copy"] = nr / (time.time() - t0)
            c.execute("CREATE TABLE k (sym SYMBOL PRIMARY KEY, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                vals = ",".join(["(%s,%s,%s)"] * 1000)
                params = [x for i in range(1000)
                          for x in (f"K{n+i}", "2026-12-11 12:00:00", n+i)]
                with c.transaction():
                    c.execute(f"INSERT INTO k VALUES {vals}", params)
                n += 1000
            out["tx1000pk"] = n / (time.time() - t0)
            c.execute("CREATE TABLE u (id LONG PRIMARY KEY, sym SYMBOL, qty LONG)")
            c.execute("CREATE UNIQUE INDEX u_sym_uq ON u (sym)")
            c.execute("INSERT INTO u VALUES (0, 'U0', 0)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                with c.transaction():
                    c.execute("UPDATE u SET sym=%s WHERE id=0", (f"U{n+1}",))
                n += 1
            out["txupdate"] = n / (time.time() - t0)
            # point SELECT (20k lookups on the symbol-PK table)
            c.execute("INSERT INTO k VALUES ('POINT', '2026-12-11 12:00:00', 1)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("SELECT qty FROM k WHERE sym = 'POINT'").fetchone(); n += 1
            out["pointsel"] = n / (time.time() - t0)
            # SAMPLE BY over the write-mixed table
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("SELECT sym, count(*) FROM t SAMPLE BY 1h ORDER BY 1").fetchall(); n += 1
            out["sampleby"] = n / (time.time() - t0)
            # compressed table scan: build a fresh sealed/vacuumed/compressed date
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
            out["scan_hot"] = n / (time.time() - t0)
            # cold scan: restart the server to drop any page cache advantage,
            # then time one long scan (repeated until >=5 s).
        p.terminate(); p.wait(timeout=20)
        p2 = start(binary, dd)
        try:
            with psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo",
                                 autocommit=True) as c2:
                n = 0; t0 = time.time()
                while time.time() - t0 < MIN:
                    c2.execute("SELECT count(*), sum(qty) FROM z").fetchone(); n += 1
                out["scan_cold"] = n / (time.time() - t0)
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
    """Hard rule: load < 2 at the START of every run."""
    deadline = time.time() + 900
    while time.time() < deadline:
        up = float(os.popen("uptime").read().split("load average: ")[1].split(",")[0])
        print(f"LOAD at start check: {up}", flush=True)
        if up < 2.0:
            return up
        time.sleep(20)
    raise SystemExit("LOAD_NEVER_QUIET")


res = {tag: {w: [] for w in WORKLOADS} for tag in ("main", "fix")}
BINARIES = [("main", A), ("fix", B)]
for rnd in range(START, START + ROUNDS):
    order = BINARIES if rnd % 2 == 0 else list(reversed(BINARIES))
    for tag, binary in order:
        if not os.path.exists(binary):
            print(f"MISSING {binary}", flush=True); continue
        wait_quiet()
        r = measure(binary, tag, rnd)
        for w in WORKLOADS: res[tag][w].append(r[w])
        print(f"round {rnd} {tag}: " + " ".join(f"{w}={r[w]:.1f}" for w in WORKLOADS), flush=True)
for w in WORKLOADS:
    if res["main"][w] and res["fix"][w]:
        a = statistics.median(res["main"][w]); b = statistics.median(res["fix"][w])
        print(f"RESULT {w}: main={a:.1f}/s fix={b:.1f}/s delta={(b/a-1)*100:+.2f}% "
              f"n={len(res['main'][w])}/{len(res['fix'][w])}", flush=True)
