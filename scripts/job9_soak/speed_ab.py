#!/usr/bin/env python3
"""Speed A/B: fixed vs pristine esuyo-server, 7 alternations per workload.

Each alternation starts a FRESH server (data in /dev/shm), seeds, then runs
the workload for ~6 s counting completed operations. Run under
~/bench/run/quiet, one workload per invocation (quiet kills after 10 min).

Usage: speed_ab.py <fixed-bin> <pristine-bin> <workload> [seconds]
Workloads: insert1, insertmulti, copy, pointselect, aggregate
"""
import json
import pathlib
import random
import shutil
import subprocess
import sys
import time

import psycopg

FIXED = sys.argv[1]
PRISTINE = sys.argv[2]
WORKLOAD = sys.argv[3]
SECS = float(sys.argv[4]) if len(sys.argv) > 4 else 6.0
PORT = 22920
ROOT = pathlib.Path("/dev/shm/soak2-speed")
PW = ROOT / "pw.txt"


def wait_up(proc, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited rc={proc.returncode}")
        try:
            c = psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo "
                                f"password=SoakPassw0rd! connect_timeout=3", autocommit=True)
            c.execute("SELECT 1")
            c.close()
            return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("server not up")


def start_server(binpath, data):
    shutil.rmtree(data, ignore_errors=True)
    data.mkdir(parents=True, exist_ok=True)
    lf = open(data.parent / "server.log", "ab")
    p = subprocess.Popen([binpath, "--data-dir", str(data), "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "scram", "--password-file", str(PW), "--user", "esuyo",
                          "--wal-sync", "batch"],
                         stdout=lf, stderr=lf, stdin=subprocess.DEVNULL)
    wait_up(p)
    return p


def conn():
    c = psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo "
                        f"password=SoakPassw0rd! connect_timeout=10", autocommit=True)
    return c


def seed(c, n=20000):
    with c.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS m (ts TIMESTAMP, id BIGINT, sym SYMBOL, px DOUBLE, qty BIGINT, amt BIGINT)")
        with cur.copy("COPY m (ts,id,sym,px,qty,amt) FROM STDIN") as cp:
            for i in range(1, n + 1):
                cp.write_row(("2026-12-11 10:00:00", i, "AAPL" if i % 5 else "MSFT", i + 0.5, i, i * 10))


def run_workload(c, workload, secs):
    ops = 0
    t_end = time.time() + secs
    nxt = 1000000
    rng = random.Random(42)
    ph5 = ",".join(["(%s,%s,%s,%s,%s,%s)"] * 5)
    while time.time() < t_end:
        if workload == "insert1":
            c.execute("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)",
                      ("2026-12-11 10:00:00", nxt, "AAPL", nxt + 0.5, nxt, nxt * 10))
            nxt += 1
            ops += 1
        elif workload == "insertmulti":
            flat = []
            for k in range(5):
                flat += ["2026-12-11 10:00:00", nxt, "AAPL", nxt + 0.5, nxt, nxt * 10]
                nxt += 1
            c.execute("INSERT INTO m VALUES " + ph5, flat)
            ops += 1
        elif workload == "copy":
            with c.cursor() as cur:
                with cur.copy("COPY m (ts,id,sym,px,qty,amt) FROM STDIN") as cp:
                    for _ in range(40):
                        cp.write_row(("2026-12-11 10:00:00", nxt, "AAPL", nxt + 0.5, nxt, nxt * 10))
                        nxt += 1
            ops += 1
        elif workload == "pointselect":
            i = rng.randint(1, 20000)
            r = c.execute("SELECT qty, amt FROM m WHERE id = %s", (i,)).fetchone()
            assert r is not None
            ops += 1
        elif workload == "aggregate":
            c.execute("SELECT sym, COUNT(*), SUM(qty) FROM m GROUP BY sym").fetchall()
            ops += 1
        else:
            raise ValueError(workload)
    return ops


def one_run(label, binpath, idx):
    data = ROOT / f"data-{label}"
    p = start_server(binpath, data)
    try:
        c = conn()
        seed(c)
        # warmup 1s (also grows WAL past any start-up effects)
        run_workload(c, WORKLOAD, 1.0)
        ops = run_workload(c, WORKLOAD, SECS)
        c.close()
        rec = {"workload": WORKLOAD, "binary": label, "alt": idx, "ops": ops,
               "secs": SECS, "ops_per_sec": round(ops / SECS, 1)}
        print(json.dumps(rec), flush=True)
        return rec
    finally:
        if p.poll() is None:
            p.terminate()
            try: p.wait(timeout=10)
            except Exception:
                p.kill(); p.wait(timeout=5)


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    PW.write_text("SoakPassw0rd!\n")
    PW.chmod(0o600)
    results = []
    for alt in range(7):
        # alternate order per round to cancel drift
        order = [("fixed", FIXED), ("pristine", PRISTINE)] if alt % 2 == 0 \
            else [("pristine", PRISTINE), ("fixed", FIXED)]
        for label, binpath in order:
            results.append(one_run(label, binpath, alt))
    for label in ("fixed", "pristine"):
        vals = sorted(r["ops_per_sec"] for r in results if r["binary"] == label)
        med = vals[len(vals) // 2]
        print(f"MEDIAN {WORKLOAD} {label} ops/s={med} all={vals}", flush=True)
    f = sorted(r["ops_per_sec"] for r in results if r["binary"] == "fixed")[3]
    p = sorted(r["ops_per_sec"] for r in results if r["binary"] == "pristine")[3]
    print(f"RESULT {WORKLOAD} fixed={f} pristine={p} delta_pct={round(100.0*(f-p)/p, 2)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
