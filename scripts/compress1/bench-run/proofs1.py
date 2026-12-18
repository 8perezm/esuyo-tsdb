#!/usr/bin/env python3
"""fix-compress1 proofs on 3-node Raft (fixed binary):
1) SIGKILL leader mid-COMPRESS -> restart -> convergence + verify rc0
2) COMPRESS -> BACKUP TO -> admin restore -> standalone counts match
3) lagging follower (wiped node3) -> restart -> catches up, counts match
Ports pg 22601-22603 raft 22604-22606, restored standalone 22609.
"""
import os, pathlib, shutil, subprocess, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

BINARY = "/home/miguel/bench/wt-fix-compress1-srv/target/release/esuyo-server"
ROOT = pathlib.Path("/home/miguel/bench/wt-fix-compress1-srv/run/proofs1")
NODES = (1, 2, 3)
PG = {n: 22600 + n for n in NODES}
RAFT = {n: 22603 + n for n in NODES}
SEC = ROOT / "secret.txt"
DIRS = {n: ROOT / f"node{n}" for n in NODES}
procs = {}
failures = []

def check(cond, msg):
    print(("OK   " if cond else "FAIL ") + msg, flush=True)
    if not cond:
        failures.append(msg)

def start_node(n):
    a = [BINARY, "--data-dir", str(DIRS[n]), "--listen", f"127.0.0.1:{PG[n]}",
         "--auth", "trust", "--user", "esuyo", "--max-connections", "100",
         "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RAFT[n]}",
         "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
         "--raft-read-mode", "readindex", "--cluster-secret-file", str(SEC)]
    for p in NODES:
        a += ["--raft-peer", f"{p}=127.0.0.1:{PG[p]}@127.0.0.1:{RAFT[p]}"]
    procs[n] = cu.spawn(a, ROOT / f"node{n}.log")
    deadline = time.time() + 120
    while time.time() < deadline:
        if procs[n].poll() is not None:
            raise SystemExit(f"node{n} exited {procs[n].returncode}")
        try:
            psycopg.connect(f"host=127.0.0.1 port={PG[n]} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close()
            return
        except Exception:
            time.sleep(0.2)
    raise SystemExit(f"node{n} never listened")

def stop_node(n, sig=15):
    p = procs.get(n)
    if p and p.poll() is None:
        p.send_signal(sig)
        try:
            p.wait(timeout=30)
        except Exception:
            p.kill()

def status(n):
    out = subprocess.run([BINARY, "admin", "--addr", f"127.0.0.1:{RAFT[n]}", "status",
                          "--cluster-secret-file", str(SEC)], capture_output=True, text=True, timeout=10)
    kv = {}
    for line in out.stdout.splitlines():
        k, sep, v = line.partition("=")
        if sep:
            kv[k.strip()] = v.strip()
    return kv

def leader():
    for n in NODES:
        if n in procs and procs[n].poll() is None and status(n).get("raft_state") == "leader":
            return n
    return None

def wait_leader(timeout=120):
    t0 = time.time()
    while time.time() - t0 < timeout:
        l = leader()
        if l:
            return l
        time.sleep(0.5)
    return None

def applied(n):
    try:
        return int(status(n).get("applied_seq", "-1"))
    except ValueError:
        return -1

def connect(n):
    return psycopg.connect(f"host=127.0.0.1 port={PG[n]} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)

def counts(n, table="maint"):
    with connect(n) as c:
        return c.execute(f"SELECT COUNT(*), COALESCE(SUM(px),0) FROM {table}").fetchone()

def verify(n):
    r = subprocess.run([BINARY, "admin", "verify-data", str(DIRS[n])], capture_output=True, text=True, timeout=300)
    return r.returncode

def wait_converged(timeout=180):
    t0 = time.time()
    while time.time() - t0 < timeout:
        seqs = [applied(n) for n in NODES if procs.get(n) and procs[n].poll() is None]
        if seqs and len(set(seqs)) == 1 and seqs[0] > 0:
            return seqs[0]
        time.sleep(1.0)
    return -1

def main():
    shutil.rmtree(ROOT, ignore_errors=True)
    ROOT.mkdir(parents=True)
    SEC.write_text("compress1-secret\n")
    for n in NODES:
        start_node(n)
    lid = wait_leader()
    check(lid is not None, f"cluster elects leader (leader={lid})")
    with connect(lid) as c:
        c.execute("CREATE TABLE maint (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        rows = [(f"2026-11-14 10:{i%60:02d}:{(i*7)%60:02d}", f"S{i%50}", float(i % 500), i) for i in range(60)]
        with c.cursor().copy("COPY maint (ts, sym, px, qty) FROM STDIN") as cp:
            for r in rows:
                cp.write_row(r)
        c.execute("INSERT INTO maint VALUES ('2026-11-15 10:00:00','AAPL',1.0,1)")
    seq = wait_converged()
    check(seq > 0, f"initial convergence applied_seq={seq} seqs={[applied(n) for n in NODES]}")

    # --- Proof 1: SIGKILL leader mid-COMPRESS ---
    with connect(lid) as c:
        c.execute("SEAL TABLE maint FOR DATE '2026-11-14'")
    # bulk up the sealed partition so compress takes measurable time
    with connect(lid) as c:
        rows = [(f"2026-11-14 11:{i%60:02d}:{(i*13)%60:02d}", f"B{i%80}", float(i % 900), i) for i in range(2000)]
        with c.cursor().copy("COPY maint (ts, sym, px, qty) FROM STDIN") as cp:
            for r in rows:
                cp.write_row(r)
        c.execute("SEAL TABLE maint FOR DATE '2026-11-14'")
    wait_converged()
    err = {}
    def do_compress():
        try:
            with connect(lid) as c:
                c.execute("COMPRESS TABLE maint FOR DATE '2026-11-14'")
        except Exception as e:
            err['e'] = str(e)
    th = threading.Thread(target=do_compress); th.start()
    time.sleep(0.15)
    stop_node(lid, sig=9)
    th.join(timeout=30)
    print(f"kill sent to leader node{lid}; compress thread err={err.get('e')!r}", flush=True)
    start_node(lid)
    lid2 = wait_leader()
    check(lid2 is not None, f"after SIGKILL+restart a leader exists (leader={lid2})")
    seq = wait_converged()
    check(seq > 0, f"post-kill convergence applied_seq={seq} seqs={[applied(n) for n in NODES]}")
    cs = {n: counts(n) for n in NODES}
    check(len(set(cs.values())) == 1, f"post-kill counts identical: {cs}")
    vs = {n: verify(n) for n in NODES}
    check(all(v == 0 for v in vs.values()), f"post-kill verify-data rc0: {vs}")
    lid = lid2

    # --- Proof 2: COMPRESS -> BACKUP -> restore -> standalone counts ---
    with connect(lid) as c:
        c.execute("COMPRESS TABLE maint FOR DATE '2026-11-14'")
        before = c.execute("SELECT COUNT(*), COALESCE(SUM(px),0) FROM maint").fetchone()
        dest = str(ROOT / "backup1")
        c.execute(f"BACKUP TO '{dest}'")
    wait_converged()
    base_counts = {n: counts(n) for n in NODES}
    check(len(set(base_counts.values())) == 1, f"pre-backup counts identical: {base_counts}")
    for n in NODES:
        stop_node(n)
    r = subprocess.run([BINARY, "admin", "restore", str(ROOT / "backup1"), str(ROOT / "restored")],
                       capture_output=True, text=True, timeout=300)
    check(r.returncode == 0, f"admin restore rc={r.returncode} {r.stderr.strip()[-200:]}")
    proc = cu.spawn([BINARY, "--data-dir", str(ROOT / "restored"), "--listen", "127.0.0.1:22609",
                     "--auth", "trust", "--user", "esuyo"], ROOT / "restored.log")
    try:
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                with psycopg.connect("host=127.0.0.1 port=22609 user=esuyo dbname=esuyo connect_timeout=2", autocommit=True) as c:
                    got = c.execute("SELECT COUNT(*), COALESCE(SUM(px),0) FROM maint").fetchone()
                break
            except Exception:
                time.sleep(0.3)
        else:
            got = None
        check(got == before, f"restored counts match pre-backup {before}: got={got}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=20)
        except Exception:
            proc.kill()

    # --- Proof 3: wiped lagging follower catches up ---
    shutil.rmtree(DIRS[3], ignore_errors=True)
    for n in NODES:
        start_node(n)
    lid = wait_leader()
    check(lid is not None, f"restarted cluster elects leader (leader={lid})")
    seq = wait_converged(timeout=240)
    check(seq > 0 and applied(3) == seq, f"wiped node3 caught up: seqs={[applied(n) for n in NODES]}")
    cs = {n: counts(n) for n in NODES}
    check(len(set(cs.values())) == 1, f"post-catchup counts identical: {cs}")
    check(verify(3) == 0, "node3 verify-data rc0 after catch-up")
    log3 = (ROOT / "node3.log").read_text(errors="replace")
    snap = [ln for ln in log3.splitlines() if "snapshot" in ln.lower()][-3:]
    print(f"node3 snapshot-related log lines: {snap}", flush=True)
    for n in NODES:
        stop_node(n)
    print(f"RESULT {'PASS' if not failures else 'FAIL'} failures={failures}", flush=True)
    return 1 if failures else 0

if __name__ == "__main__":
    sys.exit(main())
