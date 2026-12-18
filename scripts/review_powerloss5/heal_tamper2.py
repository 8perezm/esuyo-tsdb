#!/usr/bin/env python3
"""Sharper marker-masking probe: truncate all columns of a healed partition.

For each of (marker kept, marker removed) copy the healed dir, zero out the
columns of a real partition, flip a byte where possible, and run verify-data.
Prints N and rc for each case.
"""
import os, pathlib, shutil, subprocess, sys, tempfile
BIN = os.environ["ESUYO_BIN"]
d = pathlib.Path(sys.argv[1]).resolve()
mk = d / "wal" / ".healproof"
print("SOURCE", d, "MARKER", mk.is_file(), mk.read_text().strip() if mk.is_file() else "")
N = [0]
def verify(root):
    r = subprocess.run([BIN, "admin", "verify-data", str(root)],
                       capture_output=True, text=True, timeout=120)
    return r.returncode, (r.stdout.strip().splitlines() or [""])[-1]
parts = [p for p in sorted(d.glob("*/*")) if p.is_dir() and (p / ".schema").is_file()]
print("PARTS", [str(p.relative_to(d)) for p in parts])
for keep in (True, False):
    with tempfile.TemporaryDirectory() as td:
        t = pathlib.Path(td) / "x"; shutil.copytree(d, t)
        if not keep:
            (t / "wal" / ".healproof").unlink(missing_ok=True)
        # zero the largest partition's fixed-width columns (skip .schema/.checksums)
        part = max(parts, key=lambda p: sum(f.stat().st_size for f in p.iterdir() if f.is_file()))
        for f in (t / part.relative_to(d)).iterdir():
            if f.is_file() and not f.name.startswith("."):
                f.write_bytes(b"")
        rc, last = verify(t)
        N[0] += 1
        print(f"CASE marker_kept={keep} rc={rc} :: {last}")
print("N=", N[0])
