#!/usr/bin/env python3
"""Marker lifecycle: heal -> later writes -> is the marker floor stale?

Starts a 3-node cluster from a REAL healed recon dir (node 2) plus two
untouched peer dirs, writes more rows, and reports marker floor, applied_seq
and verify-data rc. A frozen floor below all new appends means the WAL
cross-check stays disabled for that partition after the heal.
"""
import json, os, pathlib, shutil, sys, time
HDIR = pathlib.Path(__file__).resolve().parents[1] / "review_durability"
sys.path.insert(0, str(HDIR))
import common
from raft_powerloss import node_args

BIN = os.environ["ESUYO_BIN"]
HEALDIR = pathlib.Path(sys.argv[1]).resolve()   # healed n2 dir
WORK = pathlib.Path(sys.argv[2]).resolve()
if WORK.exists(): shutil.rmtree(WORK)
WORK.mkdir(parents=True)
base = WORK / "data"; base.mkdir()
(WORK / "secret.txt").write_text("mk-life-secret")
shutil.copytree(HEALDIR, base / "n2")
# peers 1 and 3 come from the original workload data (untouched copies)
shutil.copytree(HEALDIR.parent.parent / "raftdata" / "n1", base / "n1")
shutil.copytree(HEALDIR.parent.parent / "raftdata" / "n3", base / "n3")
ports, raddrs = {}, {}
for n in (1, 2, 3):
    ports[n] = common.free_port(); raddrs[n] = f"127.0.0.1:{common.free_port()}"
peers = [(n, ports[n], raddrs[n]) for n in (1, 2, 3)]
procs = {}
try:
    for n in (1, 2, 3):
        args = node_args(n, ports[n], raddrs[n], peers) + [
            "--cluster-secret-file", str(WORK / "secret.txt")]
        p, _ = common.start_server(base / f"n{n}", ports[n], args,
                                   work=WORK, logname=f"life-n{n}.log", node_id=None)
        procs[n] = p
    leader = None; t0 = time.time()
    while time.time() - t0 < 40 and leader is None:
        for n in (1, 2, 3):
            try:
                with common.conn(ports[n]) as c:
                    c.execute("INSERT INTO t VALUES (999900,'2026-12-11 10:00:00','L',1.0)")
                leader = n; break
            except Exception: pass
        time.sleep(0.3)
    print("leader", leader)
    with common.conn(ports[leader]) as c:
        for i in range(50):
            c.execute(f"INSERT INTO t VALUES ({999000+i},'2026-12-11 10:00:00','L',1.0)")
    time.sleep(3)
    for n in (1, 2, 3):
        mk = base / f"n{n}" / "wal" / ".healproof"
        st = (base / f"n{n}" / ".repl_state").read_text()
        applied = [l for l in st.splitlines() if l.startswith("applied_seq=")]
        print(f"n{n} marker={mk.read_text().strip() if mk.is_file() else None} {applied}")
    common.stop_proc(procs[leader])
    procs[leader] = None
    time.sleep(1)
    for n in (1, 2, 3):
        if procs[n]: common.stop_proc(procs[n]); procs[n] = None
finally:
    for p in procs.values(): common.kill_proc(p)
