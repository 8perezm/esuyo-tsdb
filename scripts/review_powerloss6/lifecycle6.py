#!/usr/bin/env python3
"""Round-3 marker lifecycle on a REAL healed dir:
boot cluster from healed node + untouched peers, later writes,
VACUUM, SEAL, more writes -> stop -> verify-data rc=0 on all nodes;
tamper healed node (marker kept) -> rc!=0; offline backup+restore of
the healed node -> verify rc=0; tampered restored copy -> rc!=0;
plain dir copy -> rc=0. Prints N cases.

Usage: ESUYO_BIN=... python3 lifecycle6.py <healed-node-dir> <workdir>
(<healed-node-dir> = .../KEEP-recon<ci>-p1/n<k>; peers from
.../raftdata/n1,n3 relative to the keep work dir.)
"""
import os, pathlib, shutil, subprocess, sys, tempfile, time
HDIR = pathlib.Path(__file__).resolve().parents[1] / "review_durability"
sys.path.insert(0, str(HDIR))
import common
from raft_powerloss import node_args

BIN = os.environ["ESUYO_BIN"]
RECON = pathlib.Path(sys.argv[1]).resolve()   # .../KEEP-recon<ci>-p1
WORK = pathlib.Path(sys.argv[2]).resolve()
HEALED = int(sys.argv[3]) if len(sys.argv) > 3 else 1
HNAME = f"n{HEALED}"
N = [0]; FAILS = []
def ck(name, cond, detail):
    N[0] += 1
    print(f"{'PASS' if cond else 'FAIL'} {name}: {detail}", flush=True)
    if not cond: FAILS.append(name)
def verify(root):
    r = subprocess.run([BIN, "admin", "verify-data", str(root)],
                       capture_output=True, text=True, timeout=180)
    return r.returncode, (r.stdout.strip().splitlines() or [""])[-1]
def marker_line(root):
    mk = root / "wal" / ".healproof"
    return mk.read_text().strip() if mk.is_file() else None
def applied_line(root):
    try:
        st = (root / ".repl_state").read_text()
        return [l for l in st.splitlines() if l.startswith("applied_seq=")]
    except Exception as e:
        return [f"<{e}>"]

if WORK.exists(): shutil.rmtree(WORK)
WORK.mkdir(parents=True)
base = WORK / "data"; base.mkdir()
(WORK / "secret.txt").write_text("life6-secret")
for n in (1, 2, 3):
    shutil.copytree(RECON / f"n{n}", base / f"n{n}")
    shutil.copy2(RECON / f"n{n}.raft_meta.json", base / f"n{n}.raft_meta.json")
print(f"healed {HNAME} marker BEFORE:", marker_line(base / HNAME), applied_line(base / HNAME), flush=True)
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
                                   work=WORK, logname=f"life6-n{n}.log", node_id=None)
        procs[n] = p
    for n in (1, 2, 3):
        try: common.wait_up(ports[n], procs[n], timeout=40)
        except Exception as e: print(f"wait_up n{n}: {e}", flush=True)
    leader = None; t0 = time.time()
    while time.time() - t0 < 150 and leader is None:
        for n in (1, 2, 3):
            try:
                with common.conn(ports[n]) as c:
                    c.execute("INSERT INTO t VALUES (999900,'2026-12-11 10:00:00','L',1.0)")
                leader = n; break
            except Exception: pass
        time.sleep(0.3)
    ck("leader elected + first later write acked", leader is not None, f"leader={leader}")
    def find_leader(timeout=60):
        # Leadership can move after boot (vote downgrade forces a
        # fresh election); ask status instead of trusting the
        # node that acked the probe insert.
        t0 = time.time()
        while time.time() - t0 < timeout:
            for n in (1, 2, 3):
                if not procs.get(n): continue
                try:
                    with common.conn(ports[n]) as c:
                        blob = c.execute("SHOW esuyo_status").fetchone()[0]
                    kv = dict(l.split("=", 1) for l in str(blob).splitlines() if "=" in l)
                    if kv.get("raft_state") == "leader":
                        return n
                except Exception: pass
            time.sleep(0.3)
        return None
    def on_leader(fn):
        n = find_leader()
        assert n is not None, "no leader"
        with common.conn(ports[n]) as c:
            return n, fn(c)
    leader, _ = on_leader(lambda c: [c.execute(f"INSERT INTO t VALUES ({999000+i},'2026-12-11 10:00:00','L',1.0)") for i in range(50)])
    print("leader for later writes:", leader, flush=True)
    time.sleep(3)
    try:
        leader, _ = on_leader(lambda c: c.execute("VACUUM TABLE t FOR DATE '2026-12-11'"))
        vac = f"ok leader={leader}"
    except Exception as e:
        vac = f"err {e}"
    print("VACUUM:", vac, flush=True)
    time.sleep(2)
    sealed = "skip"
    try:
        def _seal(c):
            c.execute("CREATE TABLE cs (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            for i in range(5):
                c.execute(f"INSERT INTO cs VALUES ('2026-12-11 10:00:0{i}','S',{i}.5)")
            c.execute("SEAL TABLE cs")
        leader, _ = on_leader(_seal)
        sealed = f"ok leader={leader}"
    except Exception as e:
        sealed = f"err {e}"
    print("SEAL(cs clustered):", sealed, flush=True)
    time.sleep(2)
    try:
        leader, _ = on_leader(lambda c: [c.execute(f"INSERT INTO t VALUES ({998000+i},'2026-12-12 10:00:00','L',2.0)") for i in range(20)])
        w2 = f"ok leader={leader}"
    except Exception as e:
        w2 = f"err {e}"
    ck("writes after vacuum/seal acked", w2.startswith("ok"), w2)
    time.sleep(3)
    for n in (1, 2, 3):
        print(f"n{n} marker AFTER writes/vacuum/seal: {marker_line(base / f'n{n}')} {applied_line(base / f'n{n}')}", flush=True)
    for n in (1, 2, 3):
        common.stop_proc(procs[n]); procs[n] = None
    time.sleep(1)
    for n in (1, 2, 3):
        rc, last = verify(base / f"n{n}")
        ck(f"verify rc=0 n{n} after writes+vacuum+seal", rc == 0, f"rc={rc} :: {last}")
    # Tamper healed node, marker kept.
    with tempfile.TemporaryDirectory() as td:
        t = pathlib.Path(td) / "x"; shutil.copytree(base / HNAME, t)
        parts = [p for p in sorted(t.glob("*/*")) if p.is_dir() and (p / ".schema").is_file()]
        part = max(parts, key=lambda p: sum(f.stat().st_size for f in p.iterdir() if f.is_file()))
        for f in part.iterdir():
            if f.is_file() and not f.name.startswith("."): f.write_bytes(b"")
        rc, last = verify(t)
        ck(f"tamper {HNAME} after later writes rc!=0 (marker kept)", rc != 0,
           f"marker={marker_line(t)} rc={rc} :: {last}")
    # Plain dir copy.
    with tempfile.TemporaryDirectory() as td:
        t = pathlib.Path(td) / "copy"; shutil.copytree(base / HNAME, t)
        rc, last = verify(t)
        ck("dir-copy verify rc=0", rc == 0, f"rc={rc} :: {last}")
    # Offline backup + restore.
    bdest = WORK / f"backup-{HNAME}"; rdest = WORK / f"restored-{HNAME}"
    r = subprocess.run([BIN, "admin", "backup", str(base / HNAME), str(bdest)],
                       capture_output=True, text=True, timeout=300)
    ck("offline backup rc=0", r.returncode == 0, f"rc={r.returncode} :: {(r.stdout.strip().splitlines() or [''])[-1]} {r.stderr.strip()[:200]}")
    if r.returncode == 0:
        r = subprocess.run([BIN, "admin", "restore", str(bdest), str(rdest)],
                           capture_output=True, text=True, timeout=300)
        ck("offline restore rc=0", r.returncode == 0, f"rc={r.returncode} :: {(r.stdout.strip().splitlines() or [''])[-1]} {r.stderr.strip()[:200]}")
        if r.returncode == 0:
            rc, last = verify(rdest)
            ck("restored verify rc=0", rc == 0, f"rc={rc} :: {last}")
            print("restored marker:", marker_line(rdest), applied_line(rdest), flush=True)
            with tempfile.TemporaryDirectory() as td:
                t = pathlib.Path(td) / "x"; shutil.copytree(rdest, t)
                parts = [p for p in sorted(t.glob("*/*")) if p.is_dir() and (p / ".schema").is_file()]
                part = max(parts, key=lambda p: sum(f.stat().st_size for f in p.iterdir() if f.is_file()))
                for f in part.iterdir():
                    if f.is_file() and not f.name.startswith("."): f.write_bytes(b"")
                rc, last = verify(t)
                ck("tampered restored copy rc!=0", rc != 0, f"rc={rc} :: {last}")
finally:
    for p in procs.values(): common.kill_proc(p)
print(f"\nTOTAL N={N[0]}\nFAILURES: {len(FAILS)}")
for f in FAILS: print(" -", f)
sys.exit(1 if FAILS else 0)