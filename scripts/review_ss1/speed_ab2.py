#!/usr/bin/env python3
"""review_ss1 speed A/B harness (extends job9_soak/speed_ab.py).

Usage: speed_ab2.py <A-bin> <B-bin> <workload> [seconds] [labelA] [labelB]
Runs 7 alternations (A,B,A,B,...) plus an identical-binary control (A vs A)
when labelA==labelB. Each alternation starts a fresh server in /dev/shm,
seeds 20k rows, warms 1s, measures >=5s. Run under ~/bench/run/quiet.

Workloads: insert1, insertmulti, executemany, copy, pointselect,
           aggregate, selectunderwrites
"""
import json
import pathlib
import random
import shutil
import subprocess
import sys
import threading
import time

import psycopg

A = sys.argv[1]
B = sys.argv[2]
WORKLOAD = sys.argv[3]
SECS = float(sys.argv[4]) if len(sys.argv) > 4 else 6.0
LABEL_A = sys.argv[5] if len(sys.argv) > 5 else "fixed"
LABEL_B = sys.argv[6] if len(sys.argv) > 6 else "pristine"
PORT = 23550
ROOT = pathlib.Path("/dev/shm/review-ss1-speed")
PW = ROOT / "pw.txt"
STOP = threading.Event()


def wait_up(proc, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited rc={proc.returncode}")
        try:
            c = psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo "
                                f"password=ReviewPassw0rd! connect_timeout=3", autocommit=True)
            c.execute("SELECT 1").fetchone(); c.close()
            return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("server not up")


def start_server(binpath, data):
    shutil.rmtree(data, ignore_errors=True)
    data.mkdir(parents=True, exist_ok=True)
    lf = open(ROOT / "server.log", "ab")
    p = subprocess.Popen(
        [binpath, "--data-dir", str(data), "--listen", f"127.0.0.1:{PORT}",
         "--auth", "scram", "--password-file", str(PW), "--user", "esuyo",
         "--wal-sync", "batch"],
        stdout=lf, stderr=lf, stdin=subprocess.DEVNULL)
    wait_up(p)
    return p


def conn():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo "
                           f"password=ReviewPassw0rd! connect_timeout=10", autocommit=True)


def seed(c, n=20000):
    with c.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS m "
                    "(ts TIMESTAMP, id BIGINT, sym SYMBOL, px DOUBLE, qty BIGINT, amt BIGINT)")
        with cur.copy("COPY m (ts,id,sym,px,qty,amt) FROM STDIN") as cp:
            for i in range(1, n + 1):
                cp.write_row(("2026-12-11 10:00:00", i, "AAPL" if i % 5 else "MSFT",
                              i + 0.5, i, i * 10))


def run_workload(c, workload, secs):
    ops = 0
    t_end = time.time() + secs
    nxt = 1000000
    rng = random.Random(42)
    ph5 = ",".join(["(%s,%s,%s,%s,%s,%s)"] * 5)
    writer_thread = None
    if workload == "selectunderwrites":
        def w():
            wc = conn()
            k = 2000000
            while not STOP.is_set():
                try:
                    wc.execute("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)",
                               ("2026-12-11 10:00:00", k, "AAPL", k + 0.5, k, k * 10))
                    k += 1
                except Exception:
                    time.sleep(0.05)
            wc.close()
        STOP.clear()
        writer_thread = threading.Thread(target=w, daemon=True); writer_thread.start()
    try:
        while time.time() < t_end:
            if workload == "insert1":
                c.execute("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)",
                          ("2026-12-11 10:00:00", nxt, "AAPL", nxt + 0.5, nxt, nxt * 10))
                nxt += 1; ops += 1
            elif workload == "insertmulti":
                flat = []
                for _ in range(5):
                    flat += ["2026-12-11 10:00:00", nxt, "AAPL", nxt + 0.5, nxt, nxt * 10]
                    nxt += 1
                c.execute("INSERT INTO m VALUES " + ph5, flat); ops += 1
            elif workload == "executemany":
                rows = [("2026-12-11 10:00:00", nxt + k, "AAPL", nxt + k + 0.5, nxt + k,
                         (nxt + k) * 10) for k in range(50)]
                with c.cursor() as cur:
                    cur.executemany("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)", rows)
                nxt += 50; ops += 1
            elif workload == "copy":
                with c.cursor() as cur:
                    with cur.copy("COPY m (ts,id,sym,px,qty,amt) FROM STDIN") as cp:
                        for _ in range(40):
                            cp.write_row(("2026-12-11 10:00:00", nxt, "AAPL", nxt + 0.5, nxt, nxt * 10))
                            nxt += 1
                ops += 1
            elif workload in ("pointselect", "selectunderwrites"):
                i = rng.randint(1, 20000)
                r = c.execute("SELECT qty, amt FROM m WHERE id = %s", (i,)).fetchone()
                assert r is not None
                ops += 1
            elif workload == "aggregate":
                c.execute("SELECT sym, COUNT(*), SUM(qty) FROM m GROUP BY sym").fetchall()
                ops += 1
            else:
                raise ValueError(workload)
    finally:
        if writer_thread is not None:
            STOP.set(); writer_thread.join(timeout=10)
    return ops


def one_run(label, binpath, idx):
    data = ROOT / f"data-{label}"
    p = start_server(binpath, data)
    try:
        c = conn(); seed(c)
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
            try: p.wait(timeout=15)
            except Exception: p.kill(); p.wait(timeout=5)


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    PW.write_text("ReviewPassw0rd!\n"); PW.chmod(0o600)
    results = []
    for alt in range(7):
        order = [(LABEL_A, A), (LABEL_B, B)] if alt % 2 == 0 else [(LABEL_B, B), (LABEL_A, A)]
        for label, binpath in order:
            results.append(one_run(label, binpath, alt))
    for label in (LABEL_A, LABEL_B):
        vals = sorted(r["ops_per_sec"] for r in results if r["binary"] == label)
        med = vals[len(vals) // 2]
        print(f"MEDIAN {WORKLOAD} {label} ops/s={med} all={vals}", flush=True)
    a = sorted(r["ops_per_sec"] for r in results if r["binary"] == LABEL_A)[3]
    b = sorted(r["ops_per_sec"] for r in results if r["binary"] == LABEL_B)[3]
    delta = round(100.0 * (a - b) / b, 3) if b else 0
    print(f"RESULT {WORKLOAD} {LABEL_A}={a} {LABEL_B}={b} delta_pct={delta}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
