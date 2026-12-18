#!/usr/bin/env python3
"""compress3: 7-alternation speed A/B vs pristine main, release binaries.
Run under ~/bench/run/quiet on the laptop. Data dirs /dev/shm.
argv: speed3.py <main-binary> <fix-binary> [rounds] [start-round]
Workloads (>=5 s each): single INSERT, multi-row INSERT, executemany, COPY,
tx-block INSERT of 1000 rows into a SYMBOL-PK table, UPDATE in explicit tx
on a UNIQUE(sym) table (the changed validator path).
"""
import os, shutil, subprocess, sys, time, statistics
PORT = 23545
BASE = "/dev/shm/c3-speed"
BINARIES = [("main", sys.argv[1]), ("fix", sys.argv[2])]
ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 7
START_ROUND = int(sys.argv[4]) if len(sys.argv) > 4 else 0
MIN = 5.0
WORKLOADS = ("insert", "multirow", "executemany", "copy", "tx1000pk", "txupdate")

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
            psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo connect_timeout=2",
                            autocommit=True).close()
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
        with psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True) as c:
            c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            # 1: single-row INSERT loop
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                c.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', %s, %s, %s)",
                          (f"S{n % 997}", float(n % 1000), n % 100000)); n += 1
            out["insert"] = n / (time.time() - t0)
            # 2: multi-row INSERT (50 rows per statement)
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                vals = ",".join(["('2026-12-11 11:00:00',%s,%s,%s)"] * 50)
                c.execute(f"INSERT INTO t VALUES {vals}",
                          [x for i in range(50) for x in (f"M{(n+i) % 997}", float(i), n+i)])
                n += 50
            out["multirow"] = n / (time.time() - t0)
            # 3: executemany 200-row batches
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                batch = [("2026-12-13 10:00:00", f"E{(n+i)%997}", float(i), n+i) for i in range(200)]
                with c.cursor() as cur:
                    cur.executemany("INSERT INTO t VALUES (%s,%s,%s,%s)", batch)
                n += 200
            out["executemany"] = n / (time.time() - t0)
            # 4: COPY 1000-row blocks
            rows = [(f"2026-12-12 10:{i%60:02d}:{(i*7)%60:02d}", f"C{i%997}", float(i), i)
                    for i in range(1000)]
            nr = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                with c.cursor().copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
                    for r in rows: cp.write_row(r)
                nr += 1000
            out["copy"] = nr / (time.time() - t0)
            # 5: tx-block INSERT of 1000 rows into SYMBOL-PK table (changed validator path)
            c.execute("CREATE TABLE k (sym SYMBOL PRIMARY KEY, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                vals = ",".join(["(%s,%s,%s)"] * 1000)
                params = [x for i in range(1000)
                          for x in (f"K{n+i}", "2026-12-11 12:00:00", n + i)]
                with c.transaction():
                    c.execute(f"INSERT INTO k VALUES {vals}", params)
                n += 1000
            out["tx1000pk"] = n / (time.time() - t0)
            # 6: UPDATE of UNIQUE(sym) value in explicit tx (changed validator path)
            c.execute("CREATE TABLE u (id LONG PRIMARY KEY, sym SYMBOL, qty LONG)")
            c.execute("CREATE UNIQUE INDEX u_sym_uq ON u (sym)")
            c.execute("INSERT INTO u VALUES (0, 'U0', 0)")
            n = 0; t0 = time.time()
            while time.time() - t0 < MIN:
                with c.transaction():
                    c.execute("UPDATE u SET sym=%s WHERE id=0", (f"U{n+1}",))
                n += 1
            out["txupdate"] = n / (time.time() - t0)
        return out
    finally:
        p.terminate()
        try: p.wait(timeout=20)
        except Exception: p.kill()
        shutil.rmtree(dd, ignore_errors=True)
        try: os.remove(dd + ".log")
        except OSError: pass

res = {t: {w: [] for w in WORKLOADS} for t, _ in BINARIES}
for rnd in range(START_ROUND, START_ROUND + ROUNDS):
    order = BINARIES if rnd % 2 == 0 else list(reversed(BINARIES))
    for tag, binary in order:
        if not os.path.exists(binary):
            print(f"MISSING {binary}", flush=True); continue
        r = measure(binary, tag, rnd)
        for w in WORKLOADS: res[tag][w].append(r[w])
        print(f"round {rnd} {tag}: " + " ".join(f"{w}={r[w]:.0f}" for w in WORKLOADS), flush=True)
for w in WORKLOADS:
    if res["main"][w] and res["fix"][w]:
        a = statistics.median(res["main"][w]); b = statistics.median(res["fix"][w])
        print(f"RESULT {w}: main={a:.0f}/s fix={b:.0f}/s delta={(b/a-1)*100:+.2f}% "
              f"n_main={len(res['main'][w])} n_fix={len(res['fix'][w])}", flush=True)
