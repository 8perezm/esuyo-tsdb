#!/usr/bin/env python3
"""Snapshot-install-over-COMPRESS residual (compress round 2):
3-node Raft; seed + COMPRESS on leader; stop follower 3; more
writes + new symbols + another COMPRESS on leader; force
`admin snapshot` on leader; restart follower 3 (must catch up,
via snapshot install if its log is truncated); compare sym
dicts, .layout files, counts; verify-data on all nodes. Prints
whether snapshot install was observed in node3's log. N printed.
Ports 22850-22899."""
import argparse, json, os, pathlib, shutil, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import chaos_util as cu
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
root = pathlib.Path(os.path.abspath(a.out))
shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True, exist_ok=True)
sec = root / "secret.txt"; sec.write_text("snapshot-probe-secret\n")
N = (1, 2, 3); PG = {n: 22890 + n for n in N}; RAFT = {n: 22893 + n for n in N}
procs = {}; dirs = {n: root / f"node{n}" for n in N}

def kv(t):
    d = {}
    for line in t.splitlines():
        k, s, v = line.partition("=")
        if s: d[k.strip()] = v.strip()
    return d

def st(n):
    try:
        return kv(subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{RAFT[n]}", "status",
                                  "--cluster-secret-file", str(sec)], capture_output=True, text=True, timeout=10).stdout)
    except Exception as e: return {"_err": str(e)}

def leader():
    for n in N:
        if procs.get(n) and procs[n].poll() is None and st(n).get("raft_state") == "leader":
            return n
    return None

def wait_leader(timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        l = leader()
        if l is not None: return l
        time.sleep(0.4)
    return None

def conn(n):
    return psycopg.connect(f"host=127.0.0.1 port={PG[n]} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)

def start(n):
    args = [a.binary, "--data-dir", str(dirs[n]), "--listen", f"127.0.0.1:{PG[n]}",
            "--auth", "trust", "--user", "esuyo", "--max-connections", "100",
            "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RAFT[n]}",
            "--raft-election-timeout-ms", "3000-6000", "--raft-heartbeat-ms", "500",
            "--raft-read-mode", "readindex", "--cluster-secret-file", str(sec)]
    for q in N: args += ["--raft-peer", f"{q}=127.0.0.1:{PG[q]}@127.0.0.1:{RAFT[q]}"]
    procs[n] = cu.spawn(args, root / f"node{n}.log")
    end = time.time() + 90
    while time.time() < end:
        if procs[n].poll() is not None: raise SystemExit(f"node{n} exited {procs[n].returncode}")
        try: conn(n).close(); return
        except Exception: time.sleep(0.2)
    raise SystemExit(f"node{n} never listened")

def stop_node(n):
    p = procs.get(n)
    if p and p.poll() is None:
        p.terminate()
        try: p.wait(timeout=15)
        except Exception: p.kill()

def collect():
    d = {"sym": {}, "layouts": {}, "seq": {}}
    for n in N:
        p = dirs[n] / "sym"
        d["sym"][n] = p.read_text(errors="replace").splitlines() if p.exists() else []
        d["layouts"][n] = {str(f.relative_to(dirs[n])): f.read_text(errors="replace").strip()
                           for f in sorted(dirs[n].rglob(".layout"))}
        d["seq"][n] = st(n).get("applied_seq")
    return d

def seed(c, date, tag, count):
    for base in range(0, count, 6000):
        rows = [(f"{date} 10:{i%60:02d}:{(i*7)%60:02d}", f"{tag}{i%40}", 1.0, 1000 + (i % 500))
                for i in range(base, min(base + 6000, count))]
        with c.cursor().copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
            for r in rows: cp.write_row(r)

def main():
    for n in N: start(n)
    l = wait_leader()
    if l is None: raise SystemExit("no leader")
    with conn(l) as c:
        c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        seed(c, "2026-11-14", "SEED", 30000)
        seed(c, "2026-11-16", "TAIL", 100)
        c.execute("SEAL TABLE t")
        c.execute("VACUUM TABLE t FOR DATE '2026-11-14'")
        c.execute("COMPRESS TABLE t FOR DATE '2026-11-14'")
    print(f"phase1 compressed leader={l}", flush=True)
    time.sleep(3)
    stop_node(3)
    print("node3 stopped", flush=True)
    l = wait_leader()
    with conn(l) as c:
        seed(c, "2026-11-15", "POST", 30000)
        seed(c, "2026-11-17", "TAIL2", 100)
        c.execute("SEAL TABLE t")
        c.execute("VACUUM TABLE t FOR DATE '2026-11-15'")
        c.execute("COMPRESS TABLE t FOR DATE '2026-11-15'")
        for i in range(20):
            c.execute("INSERT INTO t VALUES ('2026-11-16 10:00:00',%s,1.0,%s)", (f"LATE{i}", 7000 + i))
    print("phase2 compressed + late inserts on leader", flush=True)
    # Force a raft snapshot on the leader, then more writes so the
    # lagging follower cannot just replay the tail.
    r = subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{RAFT[l]}", "snapshot",
                        "--cluster-secret-file", str(sec)], capture_output=True, text=True, timeout=120)
    print(f"admin snapshot rc={r.returncode} out={r.stdout.strip()[:200]} err={r.stderr.strip()[:200]}", flush=True)
    r = subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{RAFT[l]}", "compact",
                        "--cluster-secret-file", str(sec)], capture_output=True, text=True, timeout=120)
    print(f"admin compact rc={r.returncode} out={r.stdout.strip()[:200]} err={r.stderr.strip()[:200]}", flush=True)
    with conn(wait_leader()) as c:
        for i in range(20):
            c.execute("INSERT INTO t VALUES ('2026-11-16 11:00:00',%s,2.0,%s)", (f"AFTER{i}", 8000 + i))
    time.sleep(3)
    start(3)
    print("node3 restarted", flush=True)
    d = collect()
    end = time.time() + 180
    while time.time() < end:
        if len({str(d["seq"][n]) for n in N}) == 1 and len({tuple(d["sym"][n]) for n in N}) == 1:
            break
        time.sleep(3); d = collect()
    time.sleep(2)
    for n in N: stop_node(n)
    time.sleep(1)
    verify = {}
    for n in N:
        verify[n] = subprocess.run([a.binary, "admin", "verify-data", str(dirs[n])],
                                   capture_output=True, text=True, timeout=300).returncode
    log3 = (root / "node3.log").read_text(errors="replace")
    snap_hits = [ln for ln in log3.splitlines() if "snapshot" in ln.lower()]
    (root / "result.json").write_text(json.dumps(
        {"d": d, "verify": verify, "snap_hits_tail": snap_hits[-15:]}, indent=1, default=str))
    sym_ok = len({tuple(d["sym"][n]) for n in N}) == 1
    lay_ok = len({tuple(sorted(d["layouts"][n].items())) for n in N}) == 1
    seq_ok = len({str(d["seq"][n]) for n in N}) == 1
    ver_ok = all(v == 0 for v in verify.values())
    print(f"N snapshot_install_log_lines={len(snap_hits)} sym={[len(d['sym'][n]) for n in N]} "
          f"sym_ok={sym_ok} layouts_ok={lay_ok} seq_ok={seq_ok} seq={d['seq']} verify={verify}", flush=True)
    for ln in snap_hits[-6:]: print("LOG3:", ln[:220], flush=True)
    ok = sym_ok and lay_ok and seq_ok and ver_ok
    print("RESULT " + ("PASS" if ok else "FAIL"), flush=True)
    return 0 if ok else 1

if __name__ == "__main__":
    try: raise SystemExit(main())
    finally:
        for p in procs.values():
            try:
                if p.poll() is None: p.terminate()
            except Exception: pass
