#!/usr/bin/env python3
"""Recheck w-count convergence on arm3 dirs after settle.
Usage: recheck_w.py <bin> <root>"""
import os
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

BIN, ROOT = sys.argv[1], sys.argv[2]
PG = {1: 23230, 2: 23231, 3: 23232}
RA = {1: 23233, 2: 23234, 3: 23235}
secret = os.path.join(ROOT, "secret")


def start(i):
    args = [BIN, "--data-dir", os.path.join(ROOT, f"n{i}"),
            "--listen", f"127.0.0.1:{PG[i]}", "--raft-id", str(i)]
    for j in (1, 2, 3):
        args += ["--raft-peer", f"{j}=127.0.0.1:{PG[j]}@127.0.0.1:{RA[j]}"]
    args += ["--repl-listen", f"127.0.0.1:{RA[i]}", "--auth", "trust",
             "--cluster-secret-file", secret]
    f = open(os.path.join(ROOT, f"n{i}-recheck.log"), "ab")
    return subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT, start_new_session=True)


def cnt(i, table):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PG[i]} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    except Exception as e:
        return f"ERR {type(e).__name__}"


procs = {i: start(i) for i in (1, 2, 3)}
print({i: p.pid for i, p in procs.items()}, flush=True)
try:
    t0 = time.time()
    while time.time() - t0 < 180:
        vals = {i: cnt(i, "w") for i in (1, 2, 3)}
        wide = {i: cnt(i, "wide") for i in (1, 2, 3)}
        print(f"t={time.time()-t0:.0f}s w={vals} wide={wide}", flush=True)
        if len(set(vals.values())) == 1 and all(isinstance(v, int) for v in vals.values()):
            print(f"RECHECK_W_CONVERGED={vals}", flush=True)
            break
        time.sleep(10)
finally:
    for p in procs.values():
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            p.wait(timeout=20)
        except Exception:
            try:
                p.kill()
            except Exception:
                pass
print("RECHECK_DONE", flush=True)
