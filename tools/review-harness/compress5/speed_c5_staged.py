#!/usr/bin/env python3
"""compress5 staged-symbols inblock variant (brief step 3).

Same table/queries as review-cc3's `inblock`, except session A itself
stages NEW symbols inside the block before reading, so its snapshot
is the tagged dual snapshot:

  A: BEGIN; INSERT 50 rows with brand-new symbols; WHERE sym=<staged>;
     SELECT ... GROUP BY sym; SELECT ... row_number() OVER
     (PARTITION BY sym ...); ROLLBACK

argv: <main-binary> <fix-binary> <repeats-per-binary>
Port 23841, data under /dev/shm. Prints one line per measure and a
final main/fix mean comparison.
"""
import os, shutil, statistics, subprocess, sys, time

PORT = 23841
BASE = "/dev/shm/c5-staged-speed"
MAIN, FIX = sys.argv[1], sys.argv[2]
REPS = int(sys.argv[3]) if len(sys.argv) > 3 else 3
MIN = 5.0


def wait_quiet():
    deadline = time.time() + 900
    while time.time() < deadline:
        up = float(os.popen("uptime").read().split("load average: ")[1].split(",")[0])
        if up < 2.0:
            return up
        time.sleep(20)
    raise SystemExit("LOAD_NEVER_QUIET")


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


def measure(binary, tag, rep):
    import psycopg
    dd = f"{BASE}-{tag}-{rep}"
    shutil.rmtree(dd, ignore_errors=True)
    p = start(binary, dd)
    try:
        dsn = f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo"
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE TABLE s (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            with c.cursor().copy("COPY s (ts, sym, px, qty) FROM STDIN") as cp:
                for i in range(20000):
                    cp.write_row((f"2026-12-14 10:{i%60:02d}:{(i*7)%60:02d}",
                                  f"S{i%500}", float(i), i))
        ca = psycopg.connect(dsn, autocommit=True)
        n = 0; t0 = time.time()
        while time.time() - t0 < MIN:
            ca.execute("BEGIN")
            for j in range(50):
                ca.execute("INSERT INTO s VALUES (%s, %s, %s, %s)",
                           ("2026-12-14 11:00:00", f"ST{n}_{j}", 1.0, 1000000 + n))
            ca.execute("SELECT qty FROM s WHERE sym = %s", (f"ST{n}_7",)).fetchall()
            ca.execute("SELECT sym, count(*) FROM s GROUP BY sym").fetchall()
            ca.execute("SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM s").fetchall()
            ca.execute("ROLLBACK")
            n += 1
        rate = n / (time.time() - t0)
        print(f"inblock_staged {tag} rep={rep}: {rate:.2f} st/s (n={n})", flush=True)
        return rate
    finally:
        p.terminate()
        try:
            p.wait(timeout=20)
        except Exception:
            p.kill()
        shutil.rmtree(dd, ignore_errors=True)
        try:
            os.remove(dd + ".log")
        except OSError:
            pass


results = {"main": [], "fix": []}
for rep in range(REPS):
    order = [("main", MAIN), ("fix", FIX)] if rep % 2 == 0 else [("fix", FIX), ("main", MAIN)]
    for tag, binary in order:
        load = wait_quiet()
        print(f"measure {tag} rep={rep} load={load:.2f}", flush=True)
        results[tag].append(measure(binary, tag, rep))

m = statistics.mean(results["main"]); f = statistics.mean(results["fix"])
print(f"STAGED main_mean={m:.2f} fix_mean={f:.2f} fix_vs_main={(f-m)/m*100:+.1f}% "
      f"main={results['main']} fix={results['fix']}")
