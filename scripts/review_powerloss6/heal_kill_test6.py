#!/usr/bin/env python3
"""Round-3 SIGKILL-during-heal test.

Usage (server):
  ESUYO_BIN=<normal> HEAL_BIN=<fault> PORT_OFF=350 PYTHONPATH=... \
  PLANT_SIDECAR=1 python3 heal_kill_test6.py <harness-work> <ci> <seed> <hook> <nodes>

Reconstructs a fresh pre-heal cut, optionally plants a valid
`.checksums` sidecar on the fault nodes (so the pre_sidecar rewrite
phase actually fires), arms the fault binary at <hook>, SIGKILLs at
the hook flag. For hook=post_heal it first copies the paused node's
dir and requires verify-data rc=0 on that exact right-after-heal
snapshot (marker present, physical == proven_end, applied == floor).
Then restarts with the NORMAL binary, requires convergence + aged-ack
oracle + verify-data rc=0 on all nodes + equal column lengths, and a
final tamper case: zeroing the converged node's columns MUST give
verify-data rc!=0 with the marker still present (bounded exemption
expired once applied passed the floor).
Prints N= cases examined and FAILURES.
"""
import json, os, pathlib, random, shutil, subprocess, sys, tempfile, time
HDIR = pathlib.Path(__file__).resolve().parents[1] / "review_durability"
sys.path.insert(0, str(HDIR))
import common, powerloss as pl
from raft_powerloss import (node_args, converged_rows, oracle, verify_data,
                            reconstruct_one, ORA_CHECKED_TOTAL)

NORMAL = os.environ["ESUYO_BIN"]
FAULT = os.environ["HEAL_BIN"]
WORK = pathlib.Path(sys.argv[1]).resolve()
CI = int(sys.argv[2]); SEED = int(sys.argv[3]); HOOK = sys.argv[4]
NODES = {int(x) for x in sys.argv[5].split(",")}
PLANT = os.environ.get("PLANT_SIDECAR") == "1"
CUTS = 30
GRACE_MS = 500; ROWS = 10
FAIL = []
CASES = [0]
def fail(m): FAIL.append(m); print("FAIL: " + m, flush=True)
def case(name, cond, detail):
    CASES[0] += 1
    print(f"{'PASS' if cond else 'FAIL'} {name}: {detail}", flush=True)
    if not cond: FAIL.append(name)

# --- CRC32C for planting a valid .checksums sidecar ---
_POLY = 0x82F63B78
_TAB = []
for i in range(256):
    c = i
    for _ in range(8):
        c = (c >> 1) ^ _POLY if c & 1 else c >> 1
    _TAB.append(c)
def crc32c(data, crc=0xFFFFFFFF):
    for b in data:
        crc = _TAB[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc
def crc32c_final(data):
    return crc32c(data) ^ 0xFFFFFFFF

def plant_sidecar(part):
    files = sorted(f for f in part.iterdir()
                   if f.is_file() and not f.name.startswith(".")
                   and f.name not in (".schema",))
    lines = "# esuyo-checksums v1\n"
    for f in files:
        data = f.read_bytes()
        lines += f"{f.name} {len(data)} {crc32c_final(data):08x}\n"
    trailer = crc32c_final(lines.encode())
    (part / ".checksums").write_text(lines + f"#end {trailer:08x}\n")

def verify(root, binary=NORMAL):
    r = subprocess.run([binary, "admin", "verify-data", str(root)],
                       capture_output=True, text=True, timeout=120)
    last = (r.stdout.strip().splitlines() or [""])[-1]
    return r.returncode, last

base = WORK / "raftdata"
acks = json.loads((WORK / "acks.json").read_text())
t_start = acks[0]["ts"]; t_end = acks[-1]["ts"]
frac = (CI + 1) / (CUTS + 1)
T = int(t_start + frac * (t_end - t_start))
logs = {n: WORK / f"shim{n}.tsv" for n in (1, 2, 3)}
blobss = {n: WORK / f"blobs{n}" for n in (1, 2, 3)}

ports, raddrs = {}, {}
for n in (1, 2, 3):
    ports[n] = common.free_port(); raddrs[n] = f"127.0.0.1:{common.free_port()}"
peers = [(n, ports[n], raddrs[n]) for n in (1, 2, 3)]

def col_lengths(root):
    out = {}
    for part in sorted(root.glob("*/*")):
        if not part.is_dir(): continue
        cols = {}
        for f in part.iterdir():
            if f.is_file() and not f.name.startswith(".") and f.name != "snapshot.manifest":
                cols[f.name] = f.stat().st_size
        if cols: out[str(part.relative_to(root))] = cols
    return out

def start(nid, binary, flagfile):
    args = node_args(nid, ports[nid], raddrs[nid], peers) + [
        "--cluster-secret-file", str(WORK / "secret.txt")]
    env = None
    if nid in NODES and binary == FAULT:
        env = {"ESUYO_HEAL_HOOK": HOOK, "ESUYO_HEAL_HOOK_FILE": str(flagfile)}
    old = common.bin_path
    common.bin_path = lambda b=binary: b
    try:
        p, _ = common.start_server(recon / f"n{nid}", ports[nid], args,
                                   env_extra=env, work=WORK,
                                   logname=f"kill6-{HOOK}-{nid}-a.log", node_id=None)
    finally:
        common.bin_path = old
    return p

tag = f"{HOOK}-{'p' if PLANT else 'n'}-" + "-".join(map(str, sorted(NODES)))
recon = WORK / f"kill6recon-{tag}"
if recon.exists(): shutil.rmtree(recon)
recon.mkdir()
rng = random.Random(SEED * 1000 + CI * 10 + 1)
procs = {}
try:
    for n in (1, 2, 3):
        reconstruct_one(WORK, base, logs, blobss, n, T, rng, True, recon, CI, 1)
    if PLANT:
        for n in NODES:
            root = recon / f"n{n}"
            for part in sorted(root.glob("*/*")):
                if part.is_dir() and (part / ".schema").is_file():
                    plant_sidecar(part)
                    print(f"planted sidecar {part.relative_to(root)}", flush=True)
    flags = {n: WORK / f"hook6-{tag}-{n}.flag" for n in NODES}
    for f in flags.values(): f.unlink(missing_ok=True)
    for n in (1, 2, 3): procs[n] = start(n, FAULT if n in NODES else NORMAL, flags.get(n))
    t0 = time.time()
    while time.time() - t0 < 90 and not all(f.exists() for f in flags.values()):
        time.sleep(0.1)
    reached = all(f.exists() for f in flags.values())
    case(f"hook {HOOK} reached", reached,
         f"plant={PLANT} nodes={sorted(NODES)} flags={[str(f) for f in flags.values()]}")
    if HOOK == "post_heal" and reached:
        # Right-after-heal snapshot: marker present, heal complete,
        # SM re-apply not yet started. verify-data MUST be rc=0.
        for n in sorted(NODES):
            snap = WORK / f"postheal6-{tag}-n{n}"
            if snap.exists(): shutil.rmtree(snap)
            shutil.copytree(recon / f"n{n}", snap)
            mk = snap / "wal" / ".healproof"
            rc, last = verify(snap)
            case(f"post_heal snapshot n{n} verify rc0 marker={mk.is_file()}",
                 rc == 0 and mk.is_file(),
                 f"rc={rc} marker={mk.read_text().strip() if mk.is_file() else None!r} :: {last}")
            # Tamper the same snapshot: zero the healed partition.
            # Physical rows move off proven_end -> MUST fail. (Skip
            # the proven_end==0 sub-case where zeroing is a no-op.)
            parts = [p for p in sorted(snap.glob("*/*"))
                     if p.is_dir() and (p / ".schema").is_file()]
            end0 = True
            if mk.is_file():
                for ln in mk.read_text().splitlines():
                    f3 = ln.split("\t")
                    if len(f3) == 4 and f3[3] != "0": end0 = False
            if parts and not end0:
                for f in parts[0].iterdir():
                    if f.is_file() and not f.name.startswith("."):
                        f.write_bytes(b"")
                rc2, last2 = verify(snap)
                case(f"post_heal tamper n{n} must fail (proven>0)", rc2 != 0,
                     f"rc={rc2} :: {last2}")
            else:
                print(f"note n{n}: post_heal tamper skipped (proven_end=0 no-op shape)", flush=True)
    for n in NODES:
        common.kill_proc(procs[n]); procs[n] = None
    time.sleep(0.5)
    for n in NODES: procs[n] = start(n, NORMAL, None)
    for n in NODES: common.wait_up(ports[n], procs[n], timeout=40)
    rows = converged_rows(ports, timeout=90)
    case(f"hook {HOOK} converge after kill+restart", rows is not None,
         f"rows={len(rows) if rows is not None else None}")
    if rows is not None:
        before = ORA_CHECKED_TOTAL[0]
        oracle(rows, acks, T, GRACE_MS * 1_000_000, ROWS, CI, f"kill6-{HOOK}")
        case(f"hook {HOOK} aged-ack oracle non-vacuous", ORA_CHECKED_TOTAL[0] > before,
             f"N={ORA_CHECKED_TOTAL[0] - before}")
    for n in (1, 2, 3):
        if procs.get(n): common.stop_proc(procs[n]); procs[n] = None
    verify_data(WORK, recon, CI, f"kill6-{HOOK}")
    if FAIL: fail(f"hook {HOOK}: verify_data reported failures {FAIL}")
    width = {"id": 8, "px": 8, "ts": 8, "sym": 4}
    for n in sorted(NODES):
        root = recon / f"n{n}"
        mk = root / "wal" / ".healproof"
        print(f"node {n} marker_exists={mk.is_file()} content={mk.read_text()[:200] if mk.is_file() else ''!r}", flush=True)
        lens = col_lengths(root)
        rowsd = {p: {c: s // width.get(c, 8) for c, s in cols.items()}
                 for p, cols in lens.items()}
        ok = all(len(set(r.values())) == 1 for r in rowsd.values())
        case(f"hook {HOOK} node {n} equal column lengths", ok, f"{rowsd}")
        # Final tamper on the converged dir: marker may still be
        # present, but applied has passed the floor -> full check.
        with tempfile.TemporaryDirectory() as td:
            t = pathlib.Path(td) / "x"; shutil.copytree(root, t)
            parts = [p for p in sorted(t.glob("*/*"))
                     if p.is_dir() and (p / ".schema").is_file()]
            if parts:
                part = max(parts, key=lambda p: sum(f.stat().st_size for f in p.iterdir() if f.is_file()))
                for f in part.iterdir():
                    if f.is_file() and not f.name.startswith("."):
                        f.write_bytes(b"")
                rc3, last3 = verify(t)
                case(f"hook {HOOK} node {n} post-converge tamper must fail", rc3 != 0,
                     f"rc={rc3} :: {last3}")
finally:
    for p in list(procs.values()): common.kill_proc(p)

print(f"\nORACLE_TOTAL_CHECKED={ORA_CHECKED_TOTAL[0]}")
print(f"CASES N={CASES[0]}")
print(f"FAILURES: {len(FAIL)}")
for f in FAIL: print(" -", f)
sys.exit(1 if FAIL else 0)
