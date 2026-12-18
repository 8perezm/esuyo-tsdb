#!/usr/bin/env python3
"""Adversarial synthetic traces for the REPAIRED power-loss model.

Independent of the author's powerloss_selftest.py. Exercises fd aliasing
(dup + close of the original), rename + directory fsync (metadata), a
negative trace where an unsynced file MUST be lost, and cross-checks that
a sync of a DIFFERENT inode does not make writes durable.

Prints N (number of concrete reconstruction cases actually examined) for
every assertion so a vacuous pass cannot be reported.
"""
import pathlib, random, sys, tempfile
SD = pathlib.Path(__file__).resolve().parents[1] / "review_durability"
sys.path.insert(0, str(SD))
import powerloss as pl

ROOT = "/data"; F = ROOT + "/f"; G = ROOT + "/g"; A = ROOT + "/a"; B = ROOT + "/b"
BLOBS = {"a": b"AAAA", "b": b"BBBB", "q": b"QQQQ"}
N = [0]; FAILS = []

def op(seq, kind, path, fd=-1, off=0, ln=0, blob="-", path2="-"):
    return dict(seq=seq, ts=seq, op=kind, path=path, path2=path2,
                fd=fd, off=off, len=ln, blob=blob, failed=False)

def recon(ops, monotonic, seed):
    m = pl.Model(ROOT).replay(ops, len(ops), lambda o: BLOBS[o["blob"]])
    m.monotonic = monotonic
    with tempfile.TemporaryDirectory() as td:
        out = m.reconstruct(pathlib.Path(td) / "r", random.Random(seed))
        return {p.name: p.read_bytes() for p in out.iterdir() if p.is_file()}

def ck(name, cond, detail):
    N[0] += 1
    if not cond: FAILS.append(name)
    print(f"{'PASS' if cond else 'FAIL'} {name}: {detail}")

# A1 (positive, 20 seeds): write via fd10, dup->fd30, CLOSE the original,
# fdatasync the alias. The fsynced 4 bytes must be durable; the unsynced
# tail may or may not land (writeback frontier), but nothing past 8 bytes.
a1 = [op(1, "open", F, fd=10, ln=1), op(2, "write", F, fd=10, ln=4, blob="a"),
      op(3, "dup", F, fd=30, off=10), op(4, "close", F, fd=10),
      op(5, "fdatasync", F, fd=30), op(6, "write", F, fd=30, ln=4, blob="b"),
      op(7, "fsync", ROOT, fd=99, off=1)]  # persist the directory entry (name)
for s in range(20):
    c = recon(a1, True, s).get("f", b"")
    ck("A1 dup-alias fsync", c[:4] == b"AAAA" and len(c) in (4, 8),
       f"seed={s} content={c!r}")

# A2 (positive, 20 seeds): rename f->g then fsync the PARENT directory;
# the rename (metadata) must be durable: g present with the synced bytes,
# f absent. Directory fsync is the only durability guarantee for names.
a2 = [op(1, "open", F, fd=10, ln=1), op(2, "write", F, fd=10, ln=4, blob="a"),
      op(3, "fsync", F, fd=10), op(4, "rename", F, fd=-1, path2=G),
      op(5, "fsync", ROOT, fd=99, off=1)]
for s in range(20):
    d = recon(a2, True, s)
    ck("A2 rename+directory fsync", d.get("g") == b"AAAA" and "f" not in d,
       f"seed={s} files={d!r}")

# A3 (NEGATIVE, 40 seeds): write a, fsync b (a DIFFERENT inode).
# The a write is never synced: across seeds at least one reconstruction
# must LOSE it entirely, while b (fsynced) is always present. A model that
# credited fsync to the wrong file would never lose a -> this trace fails.
a3 = [op(1, "open", A, fd=10, ln=1), op(2, "write", A, fd=10, ln=4, blob="a"),
      op(3, "open", B, fd=11, ln=1), op(4, "write", B, fd=11, ln=4, blob="b"),
      op(5, "fdatasync", B, fd=11), op(6, "fsync", ROOT, fd=99, off=1)]
lost = 0
for s in range(40):
    d = recon(a3, True, s)
    ck("A3 fsync-other-inode keeps b", d.get("b") == b"BBBB",
       f"seed={s} files={d!r}")
    if d.get("a", b"") == b"": lost += 1
ck("A3 NEGATIVE unsynced a lost", lost > 0,
   f"lost a in {lost}/40 seeds (must be >0)")

# A4 (positive, 10 seeds): pwrite via an unlogged alias fd + fsync by the
# original fd (path-first resolution), under the NONmonotonic variant.
for s in range(10):
    d = recon([op(1, "open", F, fd=13, ln=1),
               op(2, "pwrite", F, fd=26, off=0, ln=4, blob="q"),
               op(3, "fsync", F, fd=13), op(4, "fsync", ROOT, fd=99, off=1)], False, s)
    ck("A4 unlogged alias + fsync (nonmono)", d.get("f", b"")[:4] == b"QQQQ",
       f"seed={s} content={d.get('f')!r}")

print(f"\nTOTAL model cases examined N={N[0]}")
print(f"FAILURES: {len(FAILS)}")
for f in FAILS: print(" -", f)
sys.exit(1 if FAILS else 0)
