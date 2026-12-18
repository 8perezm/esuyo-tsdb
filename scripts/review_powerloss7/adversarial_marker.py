#!/usr/bin/env python3
"""Round-6 independent adversarial study of the heal-proof exemption.

For every adversarial marker/WAL/physical state we copy a REAL healed data
dir, inject a KNOWN corruption that the full verify-data cross-check would
catch (zeroed column / truncated+flipped column), and assert verify-data
returns rc!=0.  A case that returns rc=0 with corruption present means the
exemption is active for rows the heal did NOT prove -> finding.

Clean-control cases assert rc=0 (no false positives).  N is printed and the
whole run exits 1 if any assertion fails.

Usage: ESUYO_BIN=... python3 adversarial_marker.py <healed-dir>
"""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

BIN = os.environ["ESUYO_BIN"]
D = pathlib.Path(sys.argv[1]).resolve()
MK_REL = pathlib.Path("wal/.healproof")
N = [0]
FAILS = []


def verify(root):
    r = subprocess.run([BIN, "admin", "verify-data", str(root)],
                       capture_output=True, text=True, timeout=180)
    last = (r.stdout.strip().splitlines() or [""])[-1]
    return r.returncode, last


def ck(name, cond, detail):
    N[0] += 1
    print(f"{'PASS' if cond else 'FAIL'} {name}: {detail}", flush=True)
    if not cond:
        FAILS.append(name)


def new():
    td = tempfile.TemporaryDirectory()
    t = pathlib.Path(td.name) / "x"
    shutil.copytree(D, t)
    return td, t


def parts_of(root):
    return [p for p in sorted(root.glob("*/*"))
            if p.is_dir() and (p / ".schema").is_file()]


def largest_part(root):
    ps = parts_of(root)
    if not ps:
        raise RuntimeError("no partition with .schema")
    return max(ps, key=lambda p: sum(f.stat().st_size for f in p.iterdir() if f.is_file()))


def columns(part):
    return [f for f in part.iterdir() if f.is_file() and not f.name.startswith(".")]


def zero(part):
    for f in columns(part):
        f.write_bytes(b"")


def truncflip(part):
    fs = columns(part)
    if not fs:
        return
    c = max(fs, key=lambda f: f.stat().st_size)
    b = bytearray(c.read_bytes())
    b = b[:max(1, len(b) - 16)]
    b[0] ^= 0xFF
    c.write_bytes(b)


def flip(part):
    fs = columns(part)
    if not fs:
        return
    c = max(fs, key=lambda f: f.stat().st_size)
    b = bytearray(c.read_bytes())
    if b:
        b[0] ^= 0xFF
        c.write_bytes(b)


def write_marker(root, lines):
    p = root / MK_REL
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("\n".join(lines) + ("\n" if lines else ""))


def read_marker(root):
    p = root / MK_REL
    return p.read_text() if p.is_file() else ""


print("SOURCE", D)
print("MARKER", repr(read_marker(D)))
ps = parts_of(D)
print("PARTS", [str(p.relative_to(D)) for p in ps])
P = largest_part(D)
print("TARGET_PART", P.relative_to(D))
orig = read_marker(D).strip().splitlines()
if not orig:
    print("FATAL: source dir has no heal marker; cannot study the exemption")
    sys.exit(2)
f = orig[0].split("\t")
TNAME, TDATE, FLOOR, END = f[0], f[1], f[2], f[3]
HORIZON = f[4] if len(f) > 4 else FLOOR
print("FIELDS", TNAME, TDATE, "floor", FLOOR, "proven_end", END, "horizon", HORIZON)


def run_case(name, mutate=None, corrupt="zero", expect_detect=True):
    td, root = new()
    try:
        if mutate is not None:
            mutate(root)
        target = largest_part(root)
        {"zero": zero, "truncflip": truncflip, "flip": flip}[corrupt](target)
        rc, last = verify(root)
        want = (rc != 0) if expect_detect else (rc == 0)
        ck(name, want, f"rc={rc} expect_detect={expect_detect} :: {last}")
    finally:
        td.cleanup()


def run_clean(name, mutate):
    td, root = new()
    try:
        mutate(root)
        rc, last = verify(root)
        ck(name, rc == 0, f"rc={rc} (clean control expected 0) :: {last}")
    finally:
        td.cleanup()


# --- clean controls -------------------------------------------------------
run_clean("BASE_clean", lambda r: None)
run_clean("NOMK_clean", lambda r: (r / MK_REL).unlink(missing_ok=True))

# --- corruption with the real marker (positive controls) -----------------
run_case("ZERO_marker_kept")
run_case("TRUNCFLIP_marker_kept", corrupt="truncflip")
run_case("ZERO_marker_removed", mutate=lambda r: (r / MK_REL).unlink(missing_ok=True))

# --- residual: same-length flip, no sidecar -------------------------------
run_case("FLIPONLY_marker_kept_nosidecar", corrupt="flip", expect_detect=False)

# --- adversarial marker states (all corruption must be detected) ---------
run_case("LEGACY_4FIELD_zero",
         lambda r: write_marker(r, [f"{TNAME}\t{TDATE}\t{FLOOR}\t{END}"]))
run_case("EMPTY_MARKER_zero", lambda r: write_marker(r, []))
run_case("GARBAGE_MARKER_zero",
         lambda r: write_marker(r, ["garbage line", "x\ty\tz\tw"]))
run_case("SHORT_MARKER_zero", lambda r: write_marker(r, [f"{TNAME}\t{TDATE}\t{FLOOR}"]))
run_case("OTHER_PART_MARKER_zero",
         lambda r: write_marker(r, ["other\t1970.01.01\t1\t1\t1"]))
run_case("DOUBLE_HEAL_zero",
         lambda r: write_marker(r, [f"{TNAME}\t{TDATE}\t99999\t99999\t99999"]))
# snapshot install over a healed partition: wal/ (marker + segments) replaced
run_case("SNAPSHOT_INSTALL_zero",
         lambda r: shutil.rmtree(r / "wal", ignore_errors=True))
run_clean("SNAPSHOT_INSTALL_clean",
          lambda r: shutil.rmtree(r / "wal", ignore_errors=True))
# backup/restore without the node-local marker: full check resumes
run_case("BACKUP_RESTORE_NOMK_zero",
         lambda r: (r / MK_REL).unlink(missing_ok=True))


def lower_applied(r):
    p = r / ".repl_state"
    if p.is_file():
        p.write_text(re.sub(r"(?m)^applied_seq=\d+$", "applied_seq=0", p.read_text()))


# follower heals then replay of older entries: applied_seq below the floor so
# the `seq > applied_seq` gate is open; the heal-proven floor check must catch
run_case("LOWER_APPLIED_zero", lower_applied)

print(f"\nTOTAL N={N[0]}")
print(f"FAILURES: {len(FAILS)}")
for x in FAILS:
    print(" -", x)
sys.exit(1 if FAILS else 0)
