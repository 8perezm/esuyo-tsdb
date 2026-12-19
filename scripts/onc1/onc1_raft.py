#!/usr/bin/env python3
"""3-node Raft proof for onc1: 30 cycles of multi-row upserts with new
symbols; followers identical (rows + sym file bytes); kill -9 a follower
mid-run and restart; restart whole cluster and compare. Ports in the
assigned range via --base-port (uses base+1..3 pg, base+11..13 raft)."""
import argparse, pathlib, shutil, signal, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--base-port", type=int, required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--cycles", type=int, default=30)
a = ap.parse_args()
root = pathlib.Path(a.out)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True, exist_ok=True)
secret = root / "secret.txt"
secret.write_bytes(b"onc1-raft-secret\n")
PG = {i: a.base_port + i for i in (1, 2, 3)}
RF = {i: a.base_port + 10 + i for i in (1, 2, 3)}

def node_args(nid):
    args = [a.binary, "--data-dir", str(root / f"n{nid}"), "--listen", f"127.0.0.1:{PG[nid]}",
            "--auth", "trust", "--user", "esuyo", "--max-connections", "20",
            "--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{RF[nid]}",
            "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
            "--raft-read-mode", "readindex", "--cluster-secret-file", str(secret)]
    for pid in (1, 2, 3):
        args += ["--raft-peer", f"{pid}=127.0.0.1:{PG[pid]}@127.0.0.1:{RF[pid]}"]
    return args

def admin_status(nid):
    r = subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{RF[nid]}", "status",
                        "--cluster-secret-file", str(secret)],
                       capture_output=True, text=True, timeout=10)
    out = {}
    for line in r.stdout.splitlines():
        if "=" in line:
            k, _, v = line.partition("=")
            out[k.strip()] = v.strip()
    return out

def conn(nid):
    return psycopg.connect(f"host=127.0.0.1 port={PG[nid]} user=esuyo dbname=esuyo",
                           autocommit=True, connect_timeout=5)

def fetch(nid):
    with conn(nid) as c:
        return [(int(r[0]), r[1]) for r in c.execute("SELECT qty, sym FROM kt ORDER BY qty").fetchall()]

def wait_leader(exclude=()):
    end = time.time() + 90
    while time.time() < end:
        for nid in (1, 2, 3):
            if nid in exclude:
                continue
            try:
                if admin_status(nid).get("raft_state") == "leader":
                    return nid
            except Exception:
                pass
        time.sleep(0.3)
    return None

def wait_rows(nids, want, timeout=60):
    end = time.time() + timeout
    last = {}
    while time.time() < end:
        ok = True
        for nid in nids:
            try:
                got = fetch(nid)
                last[nid] = got
                if got != want:
                    ok = False
            except Exception as e:
                last[nid] = f"{type(e).__name__}: {e}"
                ok = False
        if ok:
            return True
        time.sleep(0.3)
    print("CONVERGE TIMEOUT last=", {k: (v[:3] if isinstance(v, list) else v) for k, v in last.items()}, flush=True)
    return False

procs = {}
fails = []
try:
    for nid in (1, 2, 3):
        procs[nid] = cu.spawn(node_args(nid), root / f"srv{nid}.log")
    leader = wait_leader()
    assert leader, "no leader elected"
    print(f"leader={leader}", flush=True)
    with conn(leader) as c:
        c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty)) CLUSTER BY (sym)")
        seed = ",".join(f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(40))
        c.execute(f"INSERT INTO kt VALUES {seed}")
    expected = [(q, "BASE") for q in range(40)]
    assert wait_rows([1, 2, 3], expected), "seed convergence"
    follower_killed = None
    for cyc in range(a.cycles):
        vals = ",".join(f"('2026-12-08 11:00:00','C{cyc}_{i}',1.0,{i})" for i in range(10))
        with conn(leader) as c:
            c.execute(f"INSERT INTO kt VALUES {vals} ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym")
        for i in range(10):
            expected[i] = (i, f"C{cyc}_{i}")
        if cyc == 14:
            follower_killed = next(n for n in (1, 2, 3) if n != leader)
            p = procs[follower_killed]
            p.send_signal(signal.SIGKILL)
            p.wait(timeout=15)
            print(f"cycle {cyc}: kill -9 follower {follower_killed}", flush=True)
            procs[follower_killed] = cu.spawn(node_args(follower_killed), root / f"srv{follower_killed}.log")
        if not wait_rows([1, 2, 3], expected):
            fails.append(f"cycle {cyc} divergence")
            break
        if cyc % 10 == 0:
            print(f"cycle {cyc} converged", flush=True)
    syms = {}
    for nid in (1, 2, 3):
        sp = root / f"n{nid}" / "sym"
        syms[nid] = sp.read_bytes() if sp.exists() else b"<missing>"
    same_sym = len(set(syms.values())) == 1
    print(f"sym_bytes_equal={same_sym} sym_len={[len(v) for v in syms.values()]} rows={len(expected)}", flush=True)
    if not same_sym:
        fails.append("sym files differ")
    # Restart whole cluster.
    for nid in (1, 2, 3):
        cu.terminate(procs[nid])
    time.sleep(1)
    for nid in (1, 2, 3):
        procs[nid] = cu.spawn(node_args(nid), root / f"srv{nid}-r.log")
    leader2 = wait_leader()
    assert leader2, "no leader after restart"
    if not wait_rows([1, 2, 3], expected):
        fails.append("post-restart rows mismatch")
    for nid in (1, 2, 3):
        r = subprocess.run([a.binary, "admin", "verify-data", str(root / f"n{nid}")],
                           capture_output=True, text=True, timeout=120)
        print(f"verify-data n{nid} rc={r.returncode}", flush=True)
        if r.returncode != 0:
            fails.append(f"verify-data n{nid} rc={r.returncode}: {(r.stdout + r.stderr)[:200]}")
finally:
    for p in procs.values():
        cu.terminate(p)
print(f"RESULT {'PASS' if not fails else 'FAIL'} cycles={a.cycles} fails={fails}")
sys.exit(0 if not fails else 1)
