#!/usr/bin/env python3
"""Round-3 reviewer tamper test (heal_tamper2 + heal_tamper shapes)
on a REAL healed, converged data dir.

Cases (N printed):
  BASE   healed dir as-is -> rc=0
  ZERO   zero every column of the largest partition, marker KEPT -> rc!=0
  ZERO_NOMK same with marker removed -> rc!=0
  TRUNCFLIP truncate one column by 16B + flip a byte, marker kept -> rc!=0
  FLIPONLY flip a byte in the largest column, marker kept -> rc!=0 IF a
           sidecar covers that file (else reported as unverified INFO,
           matching base Unverified semantics for uncheckpointed data)
  MKC    marker copied into a clean copy -> rc=0
Usage: ESUYO_BIN=... python3 heal_tamper_final.py <healed-dir>
"""
import os, pathlib, shutil, subprocess, sys, tempfile
BIN = os.environ["ESUYO_BIN"]
d = pathlib.Path(sys.argv[1]).resolve()
mk = d / "wal" / ".healproof"
print("SOURCE", d, "MARKER", mk.is_file(), mk.read_text().strip() if mk.is_file() else "")
N = [0]; FAILS = []
def verify(root):
    r = subprocess.run([BIN, "admin", "verify-data", str(root)],
                       capture_output=True, text=True, timeout=120)
    return r.returncode, (r.stdout.strip().splitlines() or [""])[-1]
def ck(name, cond, detail):
    N[0] += 1
    print(f"{'PASS' if cond else 'FAIL'} {name}: {detail}", flush=True)
    if not cond: FAILS.append(name)
parts = [p for p in sorted(d.glob("*/*")) if p.is_dir() and (p / ".schema").is_file()]
print("PARTS", [str(p.relative_to(d)) for p in parts])
part = max(parts, key=lambda p: sum(f.stat().st_size for f in p.iterdir() if f.is_file()))
col = max((f for f in (d / part.relative_to(d)).iterdir()
           if f.is_file() and not f.name.startswith(".")), key=lambda f: f.stat().st_size)
sidecar = (d / part.relative_to(d)) / ".checksums"
print(f"TARGET {part.relative_to(d)} col={col.name} size={col.stat().st_size} sidecar={sidecar.is_file()}")

def fresh():
    td = tempfile.TemporaryDirectory()
    t = pathlib.Path(td.name) / "x"; shutil.copytree(d, t)
    return td, t

td, t = fresh(); rc, last = verify(t); ck("BASE rc=0", rc == 0, f"rc={rc} :: {last}"); td.cleanup()

td, t = fresh(); tp = t / part.relative_to(d)
for f in tp.iterdir():
    if f.is_file() and not f.name.startswith("."): f.write_bytes(b"")
rc, last = verify(t); ck("ZERO marker-kept rc!=0", rc != 0, f"rc={rc} :: {last}")
(t / "wal" / ".healproof").unlink(missing_ok=True)
rc, last = verify(t); ck("ZERO_NOMK rc!=0", rc != 0, f"rc={rc} :: {last}"); td.cleanup()

td, t = fresh(); c = t / col.relative_to(d); data = bytearray(c.read_bytes())
data = data[:max(1, len(data) - 16)]; data[0] ^= 0xFF; c.write_bytes(data)
rc, last = verify(t); ck("TRUNCFLIP marker-kept rc!=0", rc != 0, f"rc={rc} :: {last}"); td.cleanup()

td, t = fresh(); c = t / col.relative_to(d); data = bytearray(c.read_bytes())
if data: data[0] ^= 0xFF; c.write_bytes(data)
rc, last = verify(t)
if sidecar.is_file():
    ck("FLIPONLY sidecar-covered rc!=0", rc != 0, f"rc={rc} :: {last}")
else:
    N[0] += 1
    print(f"INFO FLIPONLY no-sidecar rc={rc} (Unverified base semantics) :: {last}", flush=True)
td.cleanup()

td, t = fresh()
(t / "wal" / ".healproof").unlink(missing_ok=True)
rc0, _ = verify(t)
if mk.is_file(): shutil.copy2(mk, t / "wal" / ".healproof")
rc1, last = verify(t); ck("MKC marker-copy rc=0", rc1 == 0, f"before={rc0} after={rc1} :: {last}"); td.cleanup()

print(f"\nTOTAL N={N[0]}\nFAILURES: {len(FAILS)}")
for f in FAILS: print(" -", f)
sys.exit(1 if FAILS else 0)
