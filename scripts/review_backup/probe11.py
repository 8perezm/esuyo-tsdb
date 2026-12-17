#!/usr/bin/env python3
"""CRC32C collision on a live data file of a full online backup:
plain verify must pass (CRC matches), deep verify should catch,
plain restore should silently produce wrong values."""
import os, sys, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, CREATE_T, sql1, ROOT, cli_verify, cli_restore, start_restored, crc_collide, crc32c  # noqa

base = os.path.join(ROOT, "probe11"); shutil.rmtree(base, ignore_errors=True)
srv = Server("p11", data_dir=os.path.join(base, "data")).start()
cur = srv.conn().cursor()
cur.execute(CREATE_T)
cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES " +
            ", ".join(f"('2026-12-11 10:00:00','S{v%7}',{float(v)},{v})" for v in range(100)))
cur.execute("SEAL TABLE t")
bk = os.path.join(base, "bk")
sql1(cur, f"BACKUP TO '{bk}'")
expected = sorted(r[0] for r in sql1(cur, "SELECT qty FROM t"))
srv.stop()
man = open(os.path.join(bk, ".esuyo-backup-manifest")).read().splitlines()
victim = None; mtime_ms = None
for ln in man:
    f = ln.split("\t")
    if f[0] == "file" and f[4].endswith("/qty") and int(f[2]) >= 64:
        victim, mtime_ms = f[4], int(f[3])
print("victim", victim)
vp = os.path.join(bk, "data", victim)
orig = open(vp, "rb").read()
patched = crc_collide(orig)
assert crc32c(patched) == crc32c(orig) and patched != orig
open(vp, "wb").write(patched)
os.utime(vp, ns=(mtime_ms * 1_000_000, mtime_ms * 1_000_000))
okp, outp = cli_verify(bk, deep=False)
okd, outd = cli_verify(bk, deep=True)
print(f"plain_verify_ok={okp} deep_verify_ok={okd}")
print("plain out:", outp[:140]); print("deep out:", outd[:180])
rdir = os.path.join(base, "rest")
okr, outr = cli_restore(bk, rdir)
print("restore_ok", okr, outr[:120])
if okr:
    rs = start_restored("p11-rest", rdir)
    rc = rs.conn().cursor()
    got = sorted(r[0] for r in sql1(rc, "SELECT qty FROM t"))
    print(f"qty-equal={got == expected} got_n={len(got)} diffs={[ (a,b) for a,b in zip(got, expected) if a!=b][:4]}")
    rs.stop()
