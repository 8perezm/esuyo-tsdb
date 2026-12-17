#!/usr/bin/env python3
"""Alternating fixed/pristine timing: standalone INSERT + COPY throughput.
7 alternations, each measured run >= 5 s. Data dirs on /dev/shm."""
import os, shutil, subprocess, sys, time, statistics

PORT = 22517
BASE = "/dev/shm/compress1-speed"
BINARIES = [("pristine", "/dev/shm/esuyo-pristine"), ("fixed", "/dev/shm/esuyo-fixed")]
ROUNDS = 7
MIN_SECS = 5.0

def start(binary, datadir):
    os.makedirs(datadir, exist_ok=True)
    log = open(datadir + ".log", "w")
    p = subprocess.Popen([binary, "--data-dir", datadir, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--user", "esuyo", "--max-connections", "20"],
                         stdout=log, stderr=subprocess.STDOUT)
    import psycopg
    deadline = time.time() + 60
    while time.time() < deadline:
        if p.poll() is not None:
            raise SystemExit(f"server exited {p.returncode}; see {datadir}.log")
        try:
            psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close()
            return p
        except Exception:
            time.sleep(0.2)
    raise SystemExit("server never listened")

def measure(binary, tag, rnd):
    import psycopg
    datadir = f"{BASE}-{tag}-{rnd}"
    shutil.rmtree(datadir, ignore_errors=True)
    p = start(binary, datadir)
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True) as c:
            c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            # INSERT: single-row statements in a tight loop, >= MIN_SECS of steady state
            n = 0
            t0 = time.time()
            while time.time() - t0 < MIN_SECS:
                c.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', %s, %s, %s)",
                          (f"S{n % 997}", float(n % 1000), n % 100000))
                n += 1
            ins_secs = time.time() - t0
            ins_rows = n
            # COPY: repeated 1000-row copies until >= MIN_SECS
            rows = [(f"2026-12-12 10:{i % 60:02d}:{(i*7) % 60:02d}", f"C{i % 997}", float(i), i) for i in range(1000)]
            nrows = 0
            t0 = time.time()
            while time.time() - t0 < MIN_SECS:
                with c.cursor().copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
                    for r in rows:
                        cp.write_row(r)
                nrows += len(rows)
            copy_secs = time.time() - t0
            return ins_rows / ins_secs, nrows / copy_secs
    finally:
        p.terminate()
        try:
            p.wait(timeout=20)
        except Exception:
            p.kill()
        shutil.rmtree(datadir, ignore_errors=True)
        try:
            os.remove(datadir + ".log")
        except OSError:
            pass

order = BINARIES if len(sys.argv) < 2 else [BINARIES[int(sys.argv[1])]]
results = {"pristine": {"ins": [], "copy": []}, "fixed": {"ins": [], "copy": []}}
for rnd in range(ROUNDS):
    for tag, binary in order:
        if not os.path.exists(binary):
            print(f"MISSING {binary}", flush=True)
            continue
        ins, copy = measure(binary, tag, rnd)
        results[tag]["ins"].append(ins)
        results[tag]["copy"].append(copy)
        print(f"round {rnd} {tag}: insert={ins:.0f}/s copy={copy:.0f}/s", flush=True)
for tag in results:
    for k in ("ins", "copy"):
        v = results[tag][k]
        if v:
            print(f"{tag} {k}: median={statistics.median(v):.0f}/s runs={[round(x) for x in v]}")
if results["pristine"]["ins"] and results["fixed"]["ins"]:
    for k in ("ins", "copy"):
        a = statistics.median(results["pristine"][k]); b = statistics.median(results["fixed"][k])
        print(f"DELTA {k}: fixed vs pristine = {(b/a - 1) * 100:+.2f}% (pristine {a:.0f}/s fixed {b:.0f}/s)")
