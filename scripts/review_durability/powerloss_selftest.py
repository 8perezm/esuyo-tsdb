#!/usr/bin/env python3
"""Synthetic self-test for the per-inode power-loss model (round-2 F2).

Proves, against a hand-built op trace (no server, no shim):
  C1  data written via fd A and fdatasync'd via a dup alias fd B
      (same inode) IS durable after the cut;
  C2  data never fsync'd through any fd is not guaranteed (may be
      wholly absent under monotonic tearing);
  C3  pwrite via a dup alias + fsync via the original fd persists;
  C4  fsync naming an fd the model never saw opened still persists
      the file's writes (path-first resolution);
  C5  truncate-by-path + fsync-by-path yields the truncated bytes;
  C6  C1 also holds under the nonmonotonic (reordered-fsync)
      tearing variant — durable bytes are identical either way.

Exits 1 on any failure. Run: python3 powerloss_selftest.py
"""
import pathlib, random, shutil, sys, tempfile
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import powerloss as pl

ROOT = "/data"
FAILS = []

def op(seq, kind, path, fd=-1, off=0, ln=0, blob="-", path2="-"):
    return dict(seq=seq, ts=seq, op=kind, path=path, path2=path2,
                fd=fd, off=off, len=ln, blob=blob, failed=False)

def run_case(name, ops, blobs, monotonic, expect):
    m = pl.Model(ROOT).replay(ops, len(ops), lambda o: blobs[o["blob"]])
    m.monotonic = monotonic
    with tempfile.TemporaryDirectory() as td:
        out = m.reconstruct(pathlib.Path(td) / "recon", random.Random(7))
        got = (out / "f").read_bytes()
    ok = expect(got)
    print(f"{'PASS' if ok else 'FAIL'} {name}: content={got!r}")
    if not ok: FAILS.append(name)

B = {"a": b"AAAA", "b": b"BBBB", "q": b"QQQQ"}
F = f"{ROOT}/f"

# C1: write fd10, dup->20, fdatasync fd20, write fd10 more (unsynced tail)
run_case("C1 dup-fsync persists (monotonic)", [
    op(1, "open", F, fd=10, ln=1),
    op(2, "write", F, fd=10, ln=4, blob="a"),
    op(3, "dup", F, fd=20, off=10),
    op(4, "fdatasync", F, fd=20),
    op(5, "write", F, fd=10, ln=4, blob="b"),
], B, True, lambda c: c[:4] == b"AAAA" and len(c) in (4, 8))

# C2: write, never sync; cutoff after write: monotonic frontier may
# or may not include it, but nothing beyond the write may appear.
run_case("C2 unsynced write bounded (monotonic)", [
    op(1, "open", F, fd=10, ln=1),
    op(2, "write", F, fd=10, ln=4, blob="a"),
], B, True, lambda c: c in (b"", b"AAAA"))

# C3: pwrite via dup alias, fsync via original fd
run_case("C3 pwrite-alias + fsync-original (monotonic)", [
    op(1, "open", F, fd=10, ln=1),
    op(2, "dup", F, fd=30, off=10),
    op(3, "pwrite", F, fd=30, off=0, ln=4, blob="q"),
    op(4, "fsync", F, fd=10),
], B, True, lambda c: c == b"QQQQ")

# C4: fsync via a never-opened fd number, resolved by path
run_case("C4 fsync by unknown fd, path resolution", [
    op(1, "open", F, fd=10, ln=1),
    op(2, "write", F, fd=10, ln=4, blob="a"),
    op(3, "fdatasync", F, fd=77),
], B, True, lambda c: c == b"AAAA")

# C5: truncate by path (fd=-1) then fsync by path
run_case("C5 truncate-by-path + fsync", [
    op(1, "open", F, fd=10, ln=1),
    op(2, "write", F, fd=10, ln=4, blob="a"),
    op(3, "fsync", F, fd=10),
    op(4, "truncate", F, fd=-1, ln=2),
    op(5, "fsync", F, fd=10),
], B, True, lambda c: c == b"AA")

# C6: C1 under nonmonotonic (reordered) tearing: durable prefix holds
run_case("C6 dup-fsync persists (nonmonotonic)", [
    op(1, "open", F, fd=10, ln=1),
    op(2, "write", F, fd=10, ln=4, blob="a"),
    op(3, "dup", F, fd=20, off=10),
    op(4, "fdatasync", F, fd=20),
    op(5, "write", F, fd=10, ln=4, blob="b"),
], B, False, lambda c: c[:4] == b"AAAA")

# C7: fdatasync on a dup alias whose trace path is "-" (fd_path was
# empty in the recorder): only the dup alias (open file description)
# can resolve the inode.
run_case("C7 dup-alias sync, empty path (monotonic)", [
    op(1, "open", F, fd=13, ln=1),
    op(2, "write", F, fd=13, ln=4, blob="a"),
    op(3, "dup", F, fd=26, off=13),
    op(4, "fdatasync", "-", fd=26),
], B, True, lambda c: c == b"AAAA")

# C8: write via an alias fd whose dup was never logged (raw-syscall
# clone): path-first resolution must still land the bytes on the
# inode, and a later fsync on the original fd persists them.
run_case("C8 unlogged-alias write by path (monotonic)", [
    op(1, "open", F, fd=13, ln=1),
    op(2, "pwrite", F, fd=26, off=0, ln=4, blob="q"),
    op(3, "fsync", F, fd=13),
], B, True, lambda c: c == b"QQQQ")

print(f"\nself-test failures: {len(FAILS)}")
sys.exit(1 if FAILS else 0)
