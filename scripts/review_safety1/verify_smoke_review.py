#!/usr/bin/env python3
"""Review-owned copy of verify_smoke.py: uses ESUYO_BIN from env instead of
a hard-coded path, and a work dir under $REVIEW_ROOT. Read-only product check.
"""
import os, pathlib, shutil, subprocess, sys

HR = os.path.expanduser("~/bench/run/hr")
sys.path.insert(0, HR)
import common

BIN = os.environ["ESUYO_BIN"]
ROOT = pathlib.Path(os.environ.get("REVIEW_ROOT", os.path.expanduser("~/bench/wt-review-safety1")))
BASE = ROOT / "hr-work" / "verify-smoke"
DATA = BASE / "data"
shutil.rmtree(BASE, ignore_errors=True)
DATA.mkdir(parents=True)
PORT = common.free_port()
proc, log = common.start_server(DATA, PORT, ["--wal-sync", "batch"], work=BASE, logname="srv.log")
common.wait_up(PORT, proc)
c = common.conn(PORT)
c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
c.execute("INSERT INTO t VALUES (1,'2026-12-11 10:00:00','AAA',1.5),(2,'2026-12-11 10:00:01','BBB',2.5),(3,'2026-12-11 10:00:02','CCC',3.5)")
c.execute("DELETE FROM t WHERE id = 2")  # forces sync_live_partition -> .checksums sidecar
c.close()
proc.terminate()
proc.wait(timeout=10)


def verify():
    r = subprocess.run([BIN, "admin", "verify-data", str(DATA)], capture_output=True, text=True)
    return r.returncode, (r.stdout + r.stderr).strip()


sides = list(DATA.rglob(".checksums"))
print("sidecars:", [str(s.relative_to(DATA)) for s in sides])
rc, out = verify()
print(f"clean verify-data rc={rc}\n{out}")
px = max(DATA.rglob("px"), key=lambda p: p.stat().st_size)
b = bytearray(px.read_bytes())
b[8] ^= 0xFF
px.write_bytes(bytes(b))
rc, out = verify()
print(f"flipped verify-data rc={rc}\n{out}")
