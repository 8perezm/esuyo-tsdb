#!/usr/bin/env python3
"""Minimal deadline-bounded repro for UPDATE inside explicit-tx block.
Each case runs in a thread with timeout; on hang, dump server stacks.
Usage: tx_update_repro.py --binary B --out D [--mode standalone|raft|manual] [--port-base 22850] [--case-timeout 30]
"""
import argparse, os, pathlib, shutil, subprocess, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import chaos_util as cu
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--mode", default="standalone", choices=["standalone", "raft", "manual"])
ap.add_argument("--port-base", type=int, default=22850)
ap.add_argument("--case-timeout", type=float, default=30.0)
a = ap.parse_args()
root = pathlib.Path(os.path.abspath(a.out))
shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True, exist_ok=True)
PB = a.port_base
procs = {}

def wait_conn(port, pid, timeout=60):
    end = time.time() + timeout
    while time.time() < end:
        if pid is not None and procs_pid(pid).poll() is not None:
            raise SystemExit(f"server exited {procs_pid(pid).returncode}")
        try:
            psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close(); return
        except Exception: time.sleep(0.2)
    raise SystemExit("server never listened")

def procs_pid(pid): return procs[pid]

def connect(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)

def dump_stacks(label):
    print(f"=== STACK DUMP {label} ===", flush=True)
    for node, p in procs.items():
        print(f"-- node {node} pid {p.pid} --", flush=True)
        # /proc stacks (kernel, may be restricted)
        try:
            for tid in sorted(os.listdir(f"/proc/{p.pid}/task")):
                try:
                    st = open(f"/proc/{p.pid}/task/{tid}/stack").read().strip().replace("\n", " | ")
                except Exception as e:
                    st = f"<{e}>"
                try: comm = open(f"/proc/{p.pid}/task/{tid}/comm").read().strip()
                except Exception: comm = "?"
                print(f"  tid {tid} {comm}: {st[:500]}", flush=True)
        except Exception as e:
            print(f"  proc err {e}", flush=True)
        # gdb backtraces
        try:
            r = subprocess.run(["gdb", "-batch", "-ex", "set pagination off", "-ex", "thread apply all bt 25",
                                "-p", str(p.pid)], capture_output=True, text=True, timeout=60)
            print(r.stdout[-12000:], flush=True)
            if r.stderr: print("gdb stderr:", r.stderr[-3000:], flush=True)
        except Exception as e:
            print(f"  gdb err {e}", flush=True)
        print(f"-- node {node} log tail --", flush=True)
        try:
            log = (root / f"node{node}.log").read_text(errors="replace").splitlines()
            for line in log[-40:]: print("   ", line, flush=True)
        except Exception as e: print("  log err", e, flush=True)

def run_case(name, conn_port, fn):
    result = {}
    def target():
        try: result["v"] = fn(connect(conn_port))
        except Exception as e: result["e"] = f"{type(e).__name__}: {e}"
    t = threading.Thread(target=target, daemon=True)
    t0 = time.time(); t.start(); t.join(a.case_timeout)
    dt = time.time() - t0
    if t.is_alive():
        print(f"CASE {name}: HUNG after {dt:.1f}s", flush=True)
        dump_stacks(name)
        return ("HUNG", None)
    if "e" in result:
        print(f"CASE {name}: ERROR {dt:.1f}s {result['e']}", flush=True); return ("ERROR", result["e"])
    print(f"CASE {name}: OK {dt:.1f}s -> {result.get('v')!r}", flush=True); return ("OK", result.get("v"))

def start_standalone():
    d = root / "standalone"; d.mkdir(parents=True, exist_ok=True)
    p = cu.spawn([a.binary, "--data-dir", str(d), "--listen", f"127.0.0.1:{PB}", "--auth", "trust",
                  "--user", "esuyo", "--max-connections", "50"], root / "node0.log")
    procs[0] = p; wait_conn(PB, 0); return PB

def start_manual():
    # manual leader + replica on one host (README example flags)
    sec = root / "secret.txt"; sec.write_text("tx-repro-manual\n")
    args_l = [a.binary, "--data-dir", str(root / "mleader"), "--listen", f"127.0.0.1:{PB}",
              "--auth", "trust", "--user", "esuyo", "--max-connections", "50",
              "--role", "leader", "--repl-listen", f"127.0.0.1:{PB+20}",
              "--cluster-secret-file", str(sec), "--node-id", "mleader1", "--ack-mode", "replicas=1"]
    procs[1] = cu.spawn(args_l, root / "node1.log"); wait_conn(PB, 1)
    args_r = [a.binary, "--data-dir", str(root / "mreplica"), "--listen", f"127.0.0.1:{PB+1}",
              "--auth", "trust", "--user", "esuyo", "--max-connections", "50",
              "--role", "replica", "--repl-listen", f"127.0.0.1:{PB+21}",
              "--follow", f"127.0.0.1:{PB+20}", "--cluster-secret-file", str(sec),
              "--node-id", "mreplica1", "--ack-mode", "replicas=1"]
    procs[2] = cu.spawn(args_r, root / "node2.log"); wait_conn(PB + 1, 2)
    time.sleep(2)
    return PB

def start_raft():
    sec = root / "secret.txt"; sec.write_text("tx-repro\n")
    N = (1, 2, 3); PG = {n: PB + n for n in N}; RAFT = {n: PB + 10 + n for n in N}
    for n in N:
        args = [a.binary, "--data-dir", str(root / f"node{n}"), "--listen", f"127.0.0.1:{PG[n]}",
                "--auth", "trust", "--user", "esuyo", "--max-connections", "50",
                "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RAFT[n]}",
                "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
                "--raft-read-mode", "readindex", "--cluster-secret-file", str(sec)]
        for q in N: args += ["--raft-peer", f"{q}=127.0.0.1:{PG[q]}@127.0.0.1:{RAFT[q]}"]
        procs[n] = cu.spawn(args, root / f"node{n}.log")
        wait_conn(PG[n], n)
    lid = None; end = time.time() + 90
    while time.time() < end and lid is None:
        for n in N:
            try:
                o = subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{RAFT[n]}", "status",
                                    "--cluster-secret-file", str(sec)], capture_output=True, text=True, timeout=10).stdout
                if "raft_state=leader" in o: lid = n; break
            except Exception: pass
        time.sleep(0.3)
    if lid is None: raise SystemExit("no leader")
    print(f"leader={lid}", flush=True); return PG[lid]

def cleanup():
    for p in procs.values():
        try:
            if p.poll() is None: p.terminate()
        except Exception: pass
    for p in procs.values():
        try: p.wait(timeout=10)
        except Exception:
            try: p.kill()
            except Exception: pass

def main():
    port = start_raft() if a.mode == "raft" else (start_manual() if a.mode == "manual" else start_standalone())
    print(f"mode={a.mode} port={port} binary={a.binary}", flush=True)
    results = []
    def setup(c):
        c.execute("CREATE TABLE IF NOT EXISTS txp (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        c.execute("DELETE FROM txp"); return "setup"
    results.append(("setup",) + run_case("setup", port, setup))
    def case_ryw(c):
        with c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','RYWNEW',1.0,1)")
            return c.execute("SELECT COUNT(*) FROM txp WHERE sym='RYWNEW'").fetchone()[0]
    results.append(("ryw",) + run_case("read-your-writes", port, case_ryw))
    def case_ret(c):
        with c.transaction():
            return c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','RETNEW',1.0,2) RETURNING sym").fetchone()[0]
    results.append(("returning",) + run_case("returning", port, case_ret))
    def case_upd(c):
        with c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','UPD0',1.0,3)")
            c.execute("UPDATE txp SET sym='UPDNEW' WHERE qty=3")
            return c.execute("SELECT sym FROM txp WHERE qty=3").fetchone()[0]
    results.append(("upd-in-block",) + run_case("update-in-block", port, case_upd))
    def case_upd_committed(c):
        with c.transaction():
            c.execute("UPDATE txp SET sym='UPD2' WHERE qty=3")
            return c.execute("SELECT sym FROM txp WHERE qty=3").fetchone()[0]
    results.append(("upd-committed",) + run_case("update-committed-row-in-block", port, case_upd_committed))
    def case_upd_ret(c):
        with c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','UPR0',1.0,7)")
            r = c.execute("UPDATE txp SET sym='UPRNEW' WHERE qty=7 RETURNING sym").fetchone()
            return r[0] if r else None
    results.append(("upd-returning",) + run_case("update-returning-staged", port, case_upd_ret))
    def case_conc(c):
        errs = []
        def blk(order):
            try:
                with connect(port) as cc:
                    with cc.transaction():
                        for s in order:
                            cc.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00',%s,1.0,8)", (s,))
            except Exception as e: errs.append(str(e))
        t1 = threading.Thread(target=blk, args=(["CONC_A", "CONC_B"],))
        t2 = threading.Thread(target=blk, args=(["CONC_B", "CONC_A"],))
        t1.start(); t2.start(); t1.join(25); t2.join(25)
        return ("alive" if (t1.is_alive() or t2.is_alive()) else ("errs=" + str(errs) if errs else "ok"))
    results.append(("concurrent",) + run_case("concurrent-blocks", port, case_conc))
    print("RESULTS", results, flush=True)
    hung = [r[0] for r in results if r[1] == "HUNG"]
    print("VERDICT " + (f"HANG:{hung}" if hung else "NO-HANG"), flush=True)
    cleanup()
    return 2 if hung else 0

if __name__ == "__main__":
    try: raise SystemExit(main())
    finally: cleanup()
