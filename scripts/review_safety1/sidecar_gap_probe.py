#!/usr/bin/env python3
"""Probe: can synced_seq advance while .checksums refresh is failing?

If yes, a bit flip in the newly appended (now unreplayed) bytes is served
silently: no sidecar covers them and WAL replay floor is past them.
"""
from __future__ import annotations

import json
import os
import pathlib
import shutil
import socket
import subprocess
import time

import psycopg

BIN = os.environ["ESUYO_BIN"]
SHIM = os.environ["SHIM"]
ROOT = pathlib.Path(os.environ.get("WORK", os.path.expanduser("~/bench/wt-review-safety1/hr-work/sidecar-gap")))
shutil.rmtree(ROOT, ignore_errors=True)
ROOT.mkdir(parents=True)
PORT = 19560


def start(with_shim, env_extra=None):
    data = ROOT / "data"
    data.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    lf = open(ROOT / "srv.log", "ab")
    if with_shim:
        env.update(LD_PRELOAD=SHIM, SHIM_ROOT=str(data), SHIM_LOG=str(ROOT / "shim.tsv"),
                   SHIM_FAIL_ERRNO="28", SHIM_FAIL_PATH_SUBSTR=".checksums.tmp")
    if env_extra:
        env.update(env_extra)
    args = [BIN, "--data-dir", str(data), "--listen", f"127.0.0.1:{PORT}", "--auth", "trust",
            "--node-id", "n1", "--wal-sync", "batch"]
    if os.environ.get("REPL"):
        sec = ROOT / "secret.txt"
        sec.write_text("bench-secret")
        args += ["--role", "leader", "--repl-listen", "127.0.0.1:19559",
                 "--cluster-secret-file", str(sec)]
    p = subprocess.Popen(
        args, stdout=lf, stderr=lf, env=env, start_new_session=True, close_fds=True)
    dsn = f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo"
    t0 = time.time()
    while time.time() - t0 < 30:
        if p.poll() is not None:
            raise RuntimeError(f"server exited {p.returncode}")
        try:
            psycopg.connect(dsn, autocommit=True, connect_timeout=2).close()
            return p, dsn
        except Exception:
            time.sleep(0.15)
    raise RuntimeError("server not up")


def stop(p):
    try:
        if p.poll() is None:
            p.terminate(); p.wait(timeout=10)
    except Exception:
        try: p.kill()
        except Exception: pass


def load(with_shim):
    p, dsn = start(with_shim)
    c = psycopg.connect(dsn, autocommit=True)
    c.execute("CREATE TABLE t (id LONG, px DOUBLE)")
    for i in range(1100):
        c.execute(f"INSERT INTO t VALUES ({i},{i}.5)")
    time.sleep(3)
    for i in range(1100, 1300):
        c.execute(f"INSERT INTO t VALUES ({i},{i}.5)")
    time.sleep(6)  # let the detached checkpoint worker finish
    c.close(); stop(p)
    state = (ROOT / "data/.repl_state").read_text()
    synced = [l for l in state.splitlines() if l.startswith("synced_seq=")]
    return synced[0] if synced else "?"


def query_sum(with_shim=False):
    p, dsn = start(with_shim)
    r = {"start": True}
    try:
        c = psycopg.connect(dsn, autocommit=True)
        try:
            r["sum"] = c.execute("SELECT sum(px) FROM t").fetchone()[0]
            r["count"] = c.execute("SELECT count(*) FROM t").fetchone()[0]
        except Exception as e:
            r["query_error"] = f"{type(e).__name__}: {str(e)[:120]}"
        c.close()
    finally:
        stop(p)
    return r


out = {}
# --- faulted run: sidecar writes always fail with ENOSPC ---
out["faulted_synced"] = load(True)
sides = list((ROOT / "data").rglob(".checksums"))
out["faulted_sidecars"] = [str(s.relative_to(ROOT / "data")) for s in sides]
out["faulted_before"] = query_sum(True)
px = max((ROOT / "data").rglob("px"), key=lambda p: p.stat().st_size)
b = bytearray(px.read_bytes())
b[16] ^= 0xFF  # flip a byte well inside the column data
px.write_bytes(bytes(b))
out["faulted_after_flip"] = query_sum(True)
out["flip_offset"] = 16
print(json.dumps(out, indent=1))
json.dump(out, open(ROOT / "result.json", "w"), indent=1)
