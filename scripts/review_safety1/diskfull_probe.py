#!/usr/bin/env python3
"""Review-owned ENOSPC / EROFS injection during writes and checkpoint.

Uses a copy of the durability shim with an env-controlled errno. For each
scenario: start esuyo under LD_PRELOAD with a fault armed after N writes or
fsyncs, run a write workload recording client-acknowledged rows, then restart
WITHOUT the shim and verify every acknowledged row is present exactly once.

Usage: ESUYO_BIN=... SHIM=... python3 diskfull_probe.py --work <dir> --out <json>
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import socket
import subprocess
import time

import psycopg


def free_port(seed):
    import random
    r = random.Random(seed)
    for _ in range(200):
        p = r.randrange(19500, 19550)
        s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", p)); s.close(); return p
        except OSError:
            s.close()
    raise RuntimeError("no port")


def start(binpath, data, port, work, shim=None, env_extra=None, node_id="n1", fresh=True):
    data = pathlib.Path(data)
    if fresh:
        shutil.rmtree(data, ignore_errors=True)
    data.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    if shim:
        env["LD_PRELOAD"] = str(shim)
        env["SHIM_ROOT"] = str(data)
        env["SHIM_LOG"] = str(pathlib.Path(work) / "shim.tsv")
    if env_extra:
        env.update({k: str(v) for k, v in env_extra.items()})
    lf = open(pathlib.Path(work) / "srv.log", "ab")
    p = subprocess.Popen(
        [binpath, "--data-dir", str(data), "--listen", f"127.0.0.1:{port}",
         "--auth", "trust", "--node-id", node_id, "--wal-sync", "batch"],
        stdout=lf, stderr=lf, env=env, start_new_session=True, close_fds=True)
    dsn = f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo"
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


def scenario(binpath, shim, work, name, errno_name, after_key, after_n, seed):
    w = pathlib.Path(work) / name
    shutil.rmtree(w, ignore_errors=True)
    w.mkdir(parents=True)
    port = free_port(seed)
    env = {"SHIM_FAIL_ERRNO": {"ENOSPC": 28, "EROFS": 30}[errno_name], after_key: after_n}
    acked, errors, lost = [], [], []
    p = None
    try:
        p, dsn = start(binpath, w / "data", port, w, shim=shim, env_extra=env)
        c = psycopg.connect(dsn, autocommit=True)
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        for i in range(400):
            try:
                c.execute(f"INSERT INTO t VALUES ({i},'2026-12-11 10:00:00','S',{i}.5)")
                acked.append(i)
            except Exception as e:
                errors.append(f"i={i}: {type(e).__name__}: {str(e)[:90]}")
                if len(errors) >= 8:
                    break
        # try a checkpoint-driving op too
        try:
            c.execute("DELETE FROM t WHERE id = -1")
        except Exception as e:
            errors.append(f"delete: {type(e).__name__}: {str(e)[:90]}")
        c.close()
        stop(p); p = None
        # fresh start without fault; verify acked rows
        p2, dsn2 = start(binpath, w / "data", port, w, shim=None, fresh=False)
        c2 = psycopg.connect(dsn2, autocommit=True)
        got = [r[0] for r in c2.execute("SELECT id FROM t ORDER BY id").fetchall()]
        lost = [i for i in acked if i not in got]
        dup = len(got) - len(set(got))
        c2.close(); stop(p2); p2 = None
        return {"name": name, "errno": errno_name, "fault": f"{after_key}={after_n}",
                "acked": len(acked), "errors": errors[:8], "lost_acked": lost[:10],
                "lost_count": len(lost), "duplicates": dup, "rows_after": len(got),
                "PASS": len(lost) == 0 and dup == 0}
    except Exception as e:
        return {"name": name, "errno": errno_name, "fault": f"{after_key}={after_n}",
                "acked": len(acked), "errors": errors[:8],
                "harness_error": f"{type(e).__name__}: {e}", "PASS": False}
    finally:
        stop(p)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default=os.environ.get("ESUYO_BIN"))
    ap.add_argument("--shim", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    w = pathlib.Path(a.work).resolve()
    shutil.rmtree(w, ignore_errors=True)
    w.mkdir(parents=True)
    cases = [
        ("write-enospc", "ENOSPC", "SHIM_FAIL_WRITE_AFTER", 25),
        ("write-eros", "EROFS", "SHIM_FAIL_WRITE_AFTER", 25),
        ("fsync-enospc", "ENOSPC", "SHIM_FAIL_FSYNC_AFTER", 20),
        ("fsync-eros", "EROFS", "SHIM_FAIL_FSYNC_AFTER", 20),
        # late write fault: only the periodic checkpoint sidecar/tree sync sees it
        ("checkpoint-enospc", "ENOSPC", "SHIM_FAIL_WRITE_AFTER", 900),
        ("checkpoint-fsync-enospc", "ENOSPC", "SHIM_FAIL_FSYNC_AFTER", 900),
    ]
    out = []
    for k, (name, errno_name, key, n) in enumerate(cases):
        r = scenario(a.bin, a.shim, w, name, errno_name, key, n, 700 + k)
        out.append(r)
        print(name, "PASS" if r["PASS"] else "FAIL", r.get("lost_count"),
              r.get("errors", [])[:1], flush=True)
    json.dump(out, open(a.out, "w"), indent=1)
    print("wrote", a.out)


if __name__ == "__main__":
    main()
