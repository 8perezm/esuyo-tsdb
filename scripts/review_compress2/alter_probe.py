#!/usr/bin/env python3
"""Decide the ALTER-prebuild interning residual (compress round 2):
on a 3-node Raft cluster, ALTER TABLE ADD COLUMN ... SYMBOL DEFAULT
<brand-new symbol> while writers insert/update OTHER brand-new
symbols concurrently, then SEAL/VACUUM/COMPRESS; compare sym dict
files, .layout files, counts, verify-data on all nodes. N printed.
Leader prebuild intern-before-propose would diverge dictionaries
(leader assigns the default's id at prebuild; a writer symbol
logging in between takes the next id on the leader but precedes
the default on followers), fencing COMPRESS on followers.
Ports 22850-22899.
"""
import argparse, json, os, pathlib, shutil, subprocess, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import chaos_util as cu
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--cycles", type=int, default=4)
ap.add_argument("--seed-rows", type=int, default=6000)
a = ap.parse_args()
root = pathlib.Path(os.path.abspath(a.out))
shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True, exist_ok=True)
sec = root / "secret.txt"; sec.write_text("alter-probe-secret\n")
N = (1, 2, 3); PG = {n: 22860 + n for n in N}; RAFT = {n: 22863 + n for n in N}
procs = {}; dirs = {n: root / f"node{n}" for n in N}
stop = threading.Event(); failed = []; lock = threading.Lock(); ops = [0]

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
    while time.time() < end and not stop.is_set():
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

def note(msg):
    with lock:
        if not failed:
            failed.append(msg); print("FAIL:", msg, flush=True)
    stop.set()

def writer(kind, wid):
    c = None; k = 0
    while not stop.is_set():
        k += 1
        try:
            if c is None or c.closed:
                l = wait_leader()
                if l is None: return
                c = conn(l)
            sym = f"W{wid}NEW{k}"
            if kind == "insert":
                c.execute("INSERT INTO t (ts,sym,px,qty) VALUES ('2026-11-20 10:00:00',%s,1.0,%s)", (sym, 900000 + wid * 1000000 + k))
            elif kind == "txinsert":
                with c.transaction():
                    c.execute("INSERT INTO t (ts,sym,px,qty) VALUES ('2026-11-20 10:00:00',%s,1.0,%s)", (sym, 800000 + wid * 1000000 + k))
            else:  # autocommit UPDATE of a 2026-11-20 row to a brand-new symbol
                c.execute("UPDATE t SET sym=%s WHERE qty=%s AND ts >= '2026-11-20'", (sym, 2000 + ((k + wid) % 500)))
            with lock: ops[0] += 1
        except Exception as e:
            m = str(e).lower()
            if "schema changed" in m or "current transaction is aborted" in m or "transaction aborted" in m:
                try:
                    if c is not None: c.close()
                except Exception: pass
                c = None
                time.sleep(0.2); continue  # retryable 40001 during ALTER
            if not stop.is_set():
                note(f"writer {kind}{wid} k={k}: {type(e).__name__}: {e}")
                return
            time.sleep(0.3)
        time.sleep(0.005)

def collect():
    d = {"sym": {}, "layouts": {}, "seq": {}, "failed": {}}
    for n in N:
        p = dirs[n] / "sym"
        d["sym"][n] = p.read_text(errors="replace").splitlines() if p.exists() else []
        d["layouts"][n] = {str(f.relative_to(dirs[n])): f.read_text(errors="replace").strip()
                           for f in sorted(dirs[n].rglob(".layout"))}
        s = st(n)
        d["seq"][n] = s.get("applied_seq"); d["failed"][n] = "failed" in str(s.get("raft_state", ""))
    return d

def main():
    for n in N: start(n)
    l = wait_leader()
    if l is None: raise SystemExit("no leader")
    with conn(l) as c:
        c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        # Seed many rows over 2026-11-14 so the ALTER prebuild window is wide.
        for base in range(0, a.seed_rows, 6000):
            rows = [(f"2026-11-14 10:{i%60:02d}:{(i*7)%60:02d}", f"SEED{i%50}", 1.0, 1000 + (i % 500))
                    for i in range(base, min(base + 6000, a.seed_rows))]
            with c.cursor().copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
                for r in rows: cp.write_row(r)
        c.execute("INSERT INTO t VALUES ('2026-11-15 10:00:00','SEEDTAIL',1.0,1)")
        # Open-date rows for the writers (2026-11-14 gets sealed).
        rows = [(f"2026-11-20 10:{i%60:02d}:{(i*7)%60:02d}", f"OPEN{i%20}", 1.0, 2000 + (i % 500)) for i in range(2000)]
        with c.cursor().copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
            for r in rows: cp.write_row(r)
    print(f"seeded {a.seed_rows} rows leader={l}", flush=True)
    threads = [threading.Thread(target=writer, args=("insert", 1), daemon=True),
               threading.Thread(target=writer, args=("txinsert", 2), daemon=True),
               threading.Thread(target=writer, args=("update", 3), daemon=True)]
    for t in threads: t.start()
    cycle_results = []
    for cyc in range(a.cycles):
        if stop.is_set(): break
        l = wait_leader()
        if l is None: note(f"cycle {cyc}: no leader"); break
        col = f"s{cyc}"
        default_sym = f"ALTERNEW{cyc}"
        t0 = time.time()
        try:
            with conn(l) as c:
                c.execute(f"ALTER TABLE t ADD COLUMN {col} SYMBOL DEFAULT '{default_sym}'")
            print(f"cycle {cyc}: ALTER +{col} DEFAULT {default_sym} took {time.time()-t0:.1f}s ops_so_far={ops[0]}", flush=True)
        except Exception as e:
            note(f"cycle {cyc} ALTER: {type(e).__name__}: {e}"); break
        # Let writers land more new symbols after the ALTER too.
        time.sleep(2)
        try:
            with conn(wait_leader()) as c:
                c.execute("SEAL TABLE t")
                c.execute("VACUUM TABLE t FOR DATE '2026-11-14'")
                c.execute("COMPRESS TABLE t FOR DATE '2026-11-14'")
                c.execute("INSERT INTO t (ts,sym,px,qty) VALUES ('2026-11-16 10:00:00','SEEDTAIL',1.0,2)")
        except Exception as e:
            note(f"cycle {cyc} SEAL/COMPRESS: {type(e).__name__}: {e}"); break
        time.sleep(2)
        d = collect()
        end = time.time() + 120
        while time.time() < end:
            if len({str(d["seq"][n]) for n in N}) == 1 and len({tuple(d["sym"][n]) for n in N}) == 1:
                break
            time.sleep(2); d = collect()
        sym_ok = len({tuple(d["sym"][n]) for n in N}) == 1
        lay_ok = len({tuple(sorted(d["layouts"][n].items())) for n in N}) == 1
        seq_ok = len({str(d["seq"][n]) for n in N}) == 1
        fs = any(d["failed"].values())
        print(f"cycle {cyc}: sym_ok={sym_ok} layouts_ok={lay_ok} seq={d['seq']} failed={d['failed']}", flush=True)
        if not sym_ok:
            for n in N:
                print(f" node{n} sym tail: {d['sym'][n][-8:]} ALTERNEW{cyc}@{d['sym'][n].index(default_sym) if default_sym in d['sym'][n] else 'ABSENT'}", flush=True)
        cycle_results.append((cyc, sym_ok, lay_ok, seq_ok, fs))
        if not (sym_ok and lay_ok and seq_ok) or fs:
            note(f"cycle {cyc} divergence sym_ok={sym_ok} lay_ok={lay_ok} seq_ok={seq_ok} failed={fs}")
            break
    stop.set()
    for t in threads: t.join(timeout=10)
    # convergence wait then final collect + verify
    d = collect()
    end = time.time() + 90
    while time.time() < end:
        sq = [d["seq"][n] for n in N]
        if len(set(map(str, sq))) == 1 and sq[0] not in (None, "-1"): break
        time.sleep(2); d = collect()
    for n, p in list(procs.items()):
        try:
            if p.poll() is None: p.terminate(); p.wait(timeout=10)
        except Exception: pass
    time.sleep(1)
    verify = {}
    for n in N:
        verify[n] = subprocess.run([a.binary, "admin", "verify-data", str(dirs[n])],
                                   capture_output=True, text=True, timeout=300).returncode
    (root / "result.json").write_text(json.dumps({"d": d, "verify": verify, "cycles": cycle_results, "ops": ops[0]}, indent=1, default=str))
    sym_ok = len({tuple(d["sym"][n]) for n in N}) == 1
    lay_ok = len({tuple(sorted(d["layouts"][n].items())) for n in N}) == 1
    seq_ok = len({str(d["seq"][n]) for n in N}) == 1
    ver_ok = all(v == 0 for v in verify.values())
    print(f"N cycles_attempted={len(cycle_results)} cycles_ok={sum(1 for r in cycle_results if r[1] and r[2] and r[3] and not r[4])} writer_ops={ops[0]}", flush=True)
    print(f"sym={[len(d['sym'][n]) for n in N]} sym_ok={sym_ok} layouts_ok={lay_ok} seq_ok={seq_ok} seq={d['seq']} verify={verify} failed={d['failed']} harness={failed}", flush=True)
    ok = sym_ok and lay_ok and seq_ok and ver_ok and not any(d["failed"].values()) and not failed and len(cycle_results) == a.cycles
    print("RESULT " + ("PASS" if ok else "FAIL"), flush=True)
    return 0 if ok else 1

if __name__ == "__main__":
    try: raise SystemExit(main())
    finally:
        for p in procs.values():
            try:
                if p.poll() is None: p.terminate()
            except Exception: pass
