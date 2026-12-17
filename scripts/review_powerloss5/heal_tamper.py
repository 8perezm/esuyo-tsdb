#!/usr/bin/env python3
"""Heal-safety negative control on a REAL healed data dir.

Usage: ESUYO_BIN=... python3 heal_tamper.py <healed-data-dir> <logfile>

Checks (prints each with rc):
  BASE  verify-data on the healed dir must be rc 0 (marker present)
  TAMP  truncate a real column file + flip a byte -> verify-data MUST rc!=0
  NOMK  same tamper with wal/.healproof removed -> MUST rc!=0
  MKC   copy marker into an otherwise clean copy of the dir -> rc 0
Also reports marker lifecycle facts: marker path/floor, sidecar presence,
and whether the tampered column had a sidecar.
"""
import os, pathlib, shutil, subprocess, sys, tempfile

BIN = os.environ["ESUYO_BIN"]
d = pathlib.Path(sys.argv[1]).resolve()
lg = pathlib.Path(sys.argv[2]) if len(sys.argv) > 2 else None
N = [0]; FAILS = []

def verify(root):
    r = subprocess.run([BIN, "admin", "verify-data", str(root)],
                       capture_output=True, text=True, timeout=120)
    last = (r.stdout.strip().splitlines() or [""])[-1]
    return r.returncode, last

def ck(name, cond, detail):
    N[0] += 1
    print(f"{'PASS' if cond else 'FAIL'} {name}: {detail}")
    if not cond: FAILS.append(name)

def find_parts(root):
    return [p for p in sorted(root.glob("*/*"))
            if p.is_dir() and (p / ".schema").is_file()]

def find_col(part):
    cols = [f for f in part.iterdir()
            if f.is_file() and not f.name.startswith(".")]
    return max(cols, key=lambda f: f.stat().st_size) if cols else None

marker = d / "wal" / ".healproof"
print(f"DATA_DIR={d}")
print(f"MARKER={marker} exists={marker.is_file()}")
if marker.is_file():
    print("MARKER_CONTENT=" + repr(marker.read_text()[:400]))
parts = find_parts(d)
print("PARTITIONS=" + repr([str(p.relative_to(d)) for p in parts]))
col = None; part = None
for p in parts:
    c = find_col(p)
    if c and c.stat().st_size > 16:
        col, part = c, p; break
if col is None:
    print("NO_COLUMN_FOUND"); sys.exit(2)
print(f"COLUMN={col.relative_to(d)} size={col.stat().st_size}")
sidecar = part / ".checksums"
print(f"SIDECAR_EXISTS={sidecar.is_file()} (under {part.relative_to(d)})")

# BASE
with tempfile.TemporaryDirectory() as td:
    clean = pathlib.Path(td) / "clean"
    shutil.copytree(d, clean)
    rc, last = verify(clean)
    ck("BASE healed dir clean", rc == 0, f"rc={rc} :: {last}")

# TAMP + NOMK
with tempfile.TemporaryDirectory() as td:
    t = pathlib.Path(td) / "tampered"
    shutil.copytree(d, t)
    c = t / col.relative_to(d)
    size = c.stat().st_size
    data = bytearray(c.read_bytes())
    data = data[:max(1, size - 16)]          # hand-truncate 16 bytes
    data[0] ^= 0xFF                          # flip a byte
    c.write_bytes(data)
    rc, last = verify(t)
    ck("TAMP truncate+flip must FAIL", rc != 0, f"rc={rc} :: {last}")
    mk = t / "wal" / ".healproof"
    if mk.exists(): mk.unlink()
    rc2, last2 = verify(t)
    ck("NOMK tamper w/o marker must FAIL", rc2 != 0, f"rc={rc2} :: {last2}")

# MKC: copy marker into clean dir
with tempfile.TemporaryDirectory() as td:
    t = pathlib.Path(td) / "markcopy"
    shutil.copytree(d, t)
    (t / "wal" / ".healproof").unlink(missing_ok=True)
    rc0, _ = verify(t)
    if marker.is_file():
        shutil.copy2(marker, t / "wal" / ".healproof")
    rc1, last1 = verify(t)
    ck("MKC marker copy clean", rc1 == 0, f"rc before={rc0} after={rc1} :: {last1}")

print(f"\nTOTAL heal-safety cases N={N[0]}")
print(f"FAILURES: {len(FAILS)}")
for f in FAILS: print(" -", f)
sys.exit(1 if FAILS else 0)
