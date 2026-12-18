#!/usr/bin/env python3
"""Force a real Raft snapshot INSTALL on a lagging follower, cut it, converge.

Usage: ESUYO_BIN=... PYTHONPATH=... PORT_OFF=250 \
       python3 snapshot_install_test.py <work-dir> [inserts]

There is no env/CLI knob for the snapshot policy (hard-coded
SnapshotPolicy::LogsSinceLast(5000) in src/repl/raft.rs:4306), so we stop a
follower, write >5000 single-row log entries through the leader until the
leader's persisted `purged` index advances, then restart the follower: its
catch-up MUST come from a snapshot install (meta `snapshot_installed` set).
"""
import json, os, pathlib, shutil, subprocess, sys, time
HDIR = pathlib.Path(__file__).resolve().parents[1] / "review_durability"
sys.path.insert(0, str(HDIR))
import common
from raft_powerloss import node_args

BIN = os.environ["ESUYO_BIN"]
WORK = pathlib.Path(sys.argv[1]).resolve()
NINS = int(sys.argv[2]) if len(sys.argv) > 2 else 11000
FAIL = []
def fail(m): FAIL.append(m); print("FAIL: " + m, flush=True)
def ck(name, cond, detail):
    print(f"{'PASS' if cond else 'FAIL'} {name}: {detail}", flush=True)
    if not cond: FAIL.append(name)

if WORK.exists(): shutil.rmtree(WORK)
WORK.mkdir(parents=True)
base = WORK / "data"; base.mkdir()
(WORK / "secret.txt").write_text("snapinst-secret")
ports, raddrs = {}, {}
for nid in (1, 2, 3):
    ports[nid] = common.free_port(); raddrs[nid] = f"127.0.0.1:{common.free_port()}"
peers = [(n, ports[n], raddrs[n]) for n in (1, 2, 3)]

def start(nid, logname):
    args = node_args(nid, ports[nid], raddrs[nid], peers) + [
        "--cluster-secret-file", str(WORK / "secret.txt")]
    p, _ = common.start_server(base / f"n{nid}", ports[nid], args,
                               work=WORK, logname=logname, node_id=None)
    return p

def meta_path(nid): return base / f"n{nid}.raft_meta.json"

def meta(nid):
    try: return json.loads(meta_path(nid).read_text())
    except Exception: return {}

def purged(nid):
    m = meta(nid)
    p = m.get("purged") or {}
    return p.get("index", 0) if isinstance(p, dict) else 0

def installed(nid):
    m = meta(nid)
    v = m.get("snapshot_installed")
    if isinstance(v, dict): return v.get("index", 0)
    return v or 0

def insert_range(c, lo, hi, table):
    for i in range(lo, hi):
        c.execute(f"INSERT INTO {table} VALUES ({i}, 1)")

def wait_leader(ports, timeout=40):
    t0 = time.time()
    while time.time() - t0 < timeout:
        for nid in (1, 2, 3):
            try:
                with common.conn(ports[nid]) as c:
                    c.execute("CREATE TABLE trades (id LONG, v LONG)")
                return nid
            except Exception:
                pass
        time.sleep(0.5)
    raise RuntimeError("no leader")

procs = {}
try:
    for n in (1, 2, 3): procs[n] = start(n, f"n{n}-a.log")
    leader = wait_leader(ports)
    print(f"leader={leader}", flush=True)
    # Stop follower 3 (a non-leader; if leader==3 pick node 1).
    lag = 3 if leader != 3 else 1
    common.kill_proc(procs[lag]); procs[lag] = None
    with common.conn(ports[leader]) as c:
        insert_range(c, 0, NINS, "trades")
    print(f"wrote {NINS} rows via leader {leader}", flush=True)
    t0 = time.time()
    while time.time() - t0 < 150 and purged(leader) <= 0:
        time.sleep(0.5)
    ck("leader purged log", purged(leader) > 0, f"purged={purged(leader)} leader={leader}")
    # Restart the lagging follower -> must receive a snapshot install.
    procs[lag] = start(lag, f"n{lag}-restart.log")
    common.wait_up(ports[lag], procs[lag], timeout=30)
    t0 = time.time()
    while time.time() - t0 < 150 and not installed(lag):
        time.sleep(0.5)
    ck("snapshot_installed set on lagging follower", installed(lag) > 0,
       f"node {lag} snapshot_installed={installed(lag)}")
    for nid in (1, 2, 3):
        m = meta(nid)
        print(f"META n{nid}: purged={purged(nid)} snapshot={m.get('snapshot')} "
              f"snapshot_installed={m.get('snapshot_installed')}", flush=True)
    t0 = time.time(); cnt = -1
    while time.time() - t0 < 90:
        with common.conn(ports[lag]) as c:
            cnt = c.execute("SELECT count(*) FROM trades").fetchone()[0]
        if cnt == NINS: break
        time.sleep(0.5)
    ck("lagging follower row count", cnt == NINS, f"node {lag} rows={cnt}/{NINS}")

    # CUT during/just after a SECOND install: stop follower again, advance
    # leader well past the next snapshot, restart it and SIGKILL quickly.
    common.kill_proc(procs[lag]); procs[lag] = None
    with common.conn(ports[leader]) as c:
        insert_range(c, NINS, 2 * NINS, "trades")
    t0 = time.time()
    while time.time() - t0 < 60 and purged(leader) <= NINS:
        time.sleep(0.5)
    procs[lag] = start(lag, f"n{lag}-cutinstall.log")
    common.wait_up(ports[lag], procs[lag], timeout=30)
    time.sleep(0.7)                       # land inside the install window
    common.kill_proc(procs[lag]); procs[lag] = None
    time.sleep(0.5)
    procs[lag] = start(lag, f"n{lag}-postcut.log")
    common.wait_up(ports[lag], procs[lag], timeout=30)
    # Wait for convergence on the full row set.
    t0 = time.time(); ok = False
    while time.time() - t0 < 90:
        try:
            counts = []
            for nid in (1, 2, 3):
                with common.conn(ports[nid]) as c:
                    counts.append(c.execute("SELECT count(*) FROM trades").fetchone()[0])
            if counts == [2 * NINS] * 3:
                ok = True; break
        except Exception:
            pass
        time.sleep(0.5)
    ck("converge after install cut", ok, f"counts={counts}")
    for nid in (1, 2, 3):
        r = subprocess.run([BIN, "admin", "verify-data", str(base / f"n{nid}")],
                           capture_output=True, text=True, timeout=120)
        ck(f"verify-data node {nid} after install cut", r.returncode == 0,
           f"rc={r.returncode} :: {(r.stdout.strip().splitlines() or [''])[-1]}")
finally:
    for p in procs.values(): common.kill_proc(p)

print(f"\nFAILURES: {len(FAIL)}")
for f in FAIL: print(" -", f)
sys.exit(1 if FAIL else 0)
