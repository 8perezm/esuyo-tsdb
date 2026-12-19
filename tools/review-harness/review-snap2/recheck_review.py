#!/usr/bin/env python3
"""Settled recheck of node2 `w` convergence after the 3-node proof.

Attribution probe for the author's 628-row lag caveat: if the follower
settles to the same count with no snapshot transfer, the lag is apply
backlog; if it comes up fenced/read-only with no RPCs, it is the
2-node/3-node fence-vote issue, not a snapshot defect.

Usage: recheck_review.py <bin> <root>
"""
import os
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

BIN, ROOT = sys.argv[1], sys.argv[2]
PG = {1: 23850, 2: 23851, 3: 23852}
RA = {1: 23853, 2: 23854, 3: 23855}
secret = os.path.join(ROOT, "secret")


def start(i):
    args = [BIN, "--data-dir", os.path.join(ROOT, f"n{i}"),
            "--listen", f"127.0.0.1:{PG[i]}", "--raft-id", str(i)]
    for j in (1, 2, 3):
        args += ["--raft-peer", f"{j}=127.0.0.1:{PG[j]}@127.0.0.1:{RA[j]}"]
    args += ["--repl-listen", f"127.0.0.1:{RA[i]}", "--auth", "trust",
             "--cluster-secret-file", secret]
    f = open(os.path.join(ROOT, f"n{i}-recheck-review.log"), "ab")
    return subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT, start_new_session=True)


def cnt(i, table):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PG[i]} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    except Exception as e:
        return f"ERR {type(e).__name__}: {str(e)[:60]}"


procs = {i: start(i) for i in (1, 2, 3)}
print(f"RECHECK_PIDS={ {i: p.pid for i, p in procs.items()} }", flush=True)
try:
    t0 = time.time()
    while time.time() - t0 < 240:
        vals = {i: cnt(i, "w") for i in (1, 2, 3)}
        wide = {i: cnt(i, "wide") for i in (1, 2, 3)}
        fenced = sum(open(os.path.join(ROOT, f"n{i}-recheck-review.log"),
                          errors="replace").read().count("fenced")
                     for i in (1, 2, 3))
        print(f"t={time.time()-t0:.0f}s w={vals} wide={wide} fenced_lines={fenced}", flush=True)
        if len(set(vals.values())) == 1 and all(isinstance(v, int) for v in vals.values()):
            print(f"RECHECK_W_CONVERGED={vals}", flush=True)
            break
        time.sleep(10)
    else:
        print("RECHECK_W_NOT_CONVERGED_IN_240S", flush=True)
finally:
    for p in procs.values():
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            p.wait(timeout=20)
        except Exception:
            try:
                os.killpg(os.getpgid(p.pid), 9)
            except Exception:
                pass
print("RECHECK_REVIEW_DONE", flush=True)
