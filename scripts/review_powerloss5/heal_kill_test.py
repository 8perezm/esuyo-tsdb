#!/usr/bin/env python3
"""SIGKILL the server at each startup-heal phase, then verify recovery.

Usage (on server, after make_fault_build.py built heal-fault-bin):
  ESUYO_BIN=<normal bin> HEAL_BIN=<fault bin> PORT_OFF=250 PYTHONPATH=... \
  python3 heal_kill_test.py <harness-work-dir-with-logs> <ci> <seed> <hook> <nodes>

Builds a FRESH pre-heal reconstruction for cut `ci`, starts all 3 nodes
(uncut ones from untouched originals), arms the fault binary on `nodes`
at phase `hook`, SIGKILLs them when the hook flag appears, restarts them
with the normal binary, and checks convergence / oracle / verify-data /
marker / equal column lengths / no acked row lost.
"""
import json, os, pathlib, random, shutil, subprocess, sys, time
HDIR = pathlib.Path(__file__).resolve().parents[1] / "review_durability"
sys.path.insert(0, str(HDIR))
import common, powerloss as pl
from raft_powerloss import (node_args, converged_rows, oracle, verify_data,
                            reconstruct_one, copy_uncut, ORA_CHECKED_TOTAL)

NORMAL = os.environ["ESUYO_BIN"]
FAULT = os.environ["HEAL_BIN"]
WORK = pathlib.Path(sys.argv[1]).resolve()
CI = int(sys.argv[2]); SEED = int(sys.argv[3]); HOOK = sys.argv[4]
NODES = {int(x) for x in sys.argv[5].split(",")}
CUTS = 30
GRACE_MS = 500; ROWS = 10
FAIL = []
def fail(m): FAIL.append(m); print("FAIL: " + m, flush=True)

base = WORK / "raftdata"
acks = json.loads((WORK / "acks.json").read_text())
t_start = acks[0]["ts"]; t_end = acks[-1]["ts"]
frac = (CI + 1) / (CUTS + 1)
T = int(t_start + frac * (t_end - t_start))
logs = {n: WORK / f"shim{n}.tsv" for n in (1, 2, 3)}
blobss = {n: WORK / f"blobs{n}" for n in (1, 2, 3)}

# fresh ports for this run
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
                                   logname=f"kill-{HOOK}-{nid}-a.log", node_id=None)
    finally:
        common.bin_path = old
    return p

recon = WORK / f"killrecon-{HOOK}-{'-'.join(map(str, sorted(NODES)))}"
if recon.exists(): shutil.rmtree(recon)
recon.mkdir()
rng = random.Random(SEED * 1000 + CI * 10 + 1)
procs = {}
try:
    for n in (1, 2, 3):
        # Reconstruct ALL three in the same order/seed as the harness so the
        # trees (and therefore the heal trigger) are byte-identical.
        reconstruct_one(WORK, base, logs, blobss, n, T, rng, True, recon, CI, 1)
    procs = {}
    flags = {n: WORK / f"hook-{HOOK}-{n}.flag" for n in NODES}
    for f in flags.values(): f.unlink(missing_ok=True)
    for n in (1, 2, 3): procs[n] = start(n, FAULT if n in NODES else NORMAL, flags.get(n))
    # wait for every fault node to reach the hook
    t0 = time.time()
    while time.time() - t0 < 90 and not all(f.exists() for f in flags.values()):
        time.sleep(0.1)
    reached = all(f.exists() for f in flags.values())
    print(f"HOOK {HOOK} reached={reached} flags={[str(f) for f in flags.values()]}", flush=True)
    if not reached:
        fail(f"hook {HOOK} never reached on all fault nodes")
    # SIGKILL exactly there
    for n in NODES:
        common.kill_proc(procs[n]); procs[n] = None
    time.sleep(0.5)
    # restart with the NORMAL binary
    for n in NODES: procs[n] = start(n, NORMAL, None)
    for n in NODES: common.wait_up(ports[n], procs[n], timeout=40)
    # converge + oracle + verify
    rows = converged_rows(ports, timeout=90)
    if rows is None:
        fail(f"hook {HOOK}: cluster did not converge after kill+restart")
    else:
        oracle(rows, acks, T, GRACE_MS * 1_000_000, ROWS, CI, f"kill-{HOOK}")
    verify_data(WORK, recon, CI, f"kill-{HOOK}")
    # structural checks on each killed node
    for n in NODES:
        root = recon / f"n{n}"
        mk = root / "wal" / ".healproof"
        print(f"node {n} marker_exists={mk.is_file()} content={mk.read_text()[:200] if mk.is_file() else ''!r}", flush=True)
        lens = col_lengths(root)
        # Normalise BYTE lengths to row counts by column width (fixed-width
        # id/px/ts = 8 B, sym = 4 B offsets). Raw byte lengths differ by type.
        width = {"id": 8, "px": 8, "ts": 8, "sym": 4}
        rows = {p: {c: s // width.get(c, 8) for c, s in cols.items()}
                for p, cols in lens.items()}
        ok = all(len(set(r.values())) == 1 for r in rows.values())
        print(f"node {n} column row-counts equal={ok} :: {rows}", flush=True)
        if not ok: fail(f"hook {HOOK} node {n}: unequal column lengths after heal kill")
finally:
    for p in list(procs.values()): common.kill_proc(p)

print(f"\nORACLE_TOTAL_CHECKED={ORA_CHECKED_TOTAL[0]}")
print(f"FAILURES: {len(FAIL)}")
for f in FAIL: print(" -", f)
sys.exit(1 if FAIL else 0)
