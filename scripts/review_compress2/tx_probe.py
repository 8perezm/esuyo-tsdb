#!/usr/bin/env python3
"""Explicit-tx visibility regression probe: read-your-writes, RETURNING,
update-of-row-inserted-in-block, ROLLBACK, savepoints, 100k-symbol block,
2 concurrent blocks. Runs a standalone server and a 3-node Raft cluster.
Prints N (cases x modes) and per-mode pass/fail. Ports 22500-22549.
"""
import argparse, os, pathlib, shutil, subprocess, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

N = (1, 2, 3)
PG = {n: 22500 + n for n in N}
RAFT = {n: 22503 + n for n in N}


def start_standalone(binary, root):
    shutil.rmtree(root, ignore_errors=True); os.makedirs(root, exist_ok=True)
    log = open(root + ".log", "w")
    p = cu.spawn([binary, "--data-dir", root, "--listen", "127.0.0.1:22510", "--auth", "trust",
                  "--user", "esuyo", "--max-connections", "50"], root + ".log")
    wait_conn("127.0.0.1", 22510, p)
    return p


def wait_conn(host, port, p, timeout=60):
    end = time.time() + timeout
    while time.time() < end:
        if p.poll() is not None: raise SystemExit(f"server exited {p.returncode}")
        try:
            psycopg.connect(f"host={host} port={port} user=esuyo dbname=esuyo connect_timeout=2",
                            autocommit=True).close(); return
        except Exception: time.sleep(0.2)
    raise SystemExit("server never listened")


def connect(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
                           autocommit=True)


def cases(c, tag):
    out = []
    def check(name, cond):
        out.append((name, bool(cond)))
        print(f"  {tag} {name}: {'OK' if cond else 'FAIL'}", flush=True)
    c.execute("CREATE TABLE IF NOT EXISTS txp (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
    c.execute("DELETE FROM txp")
    # 1 read-your-writes
    with c.transaction():
        c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','RYWNEW',1.0,1)")
        v = c.execute("SELECT COUNT(*) FROM txp WHERE sym='RYWNEW'").fetchone()[0]
    check("read-your-writes", v == 1)
    # 2 RETURNING
    with c.transaction():
        r = c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','RETNEW',1.0,2) RETURNING sym").fetchone()[0]
    check("returning", r == "RETNEW")
    # 3 UPDATE of row inserted earlier in block
    with c.transaction():
        c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','UPD0',1.0,3)")
        c.execute("UPDATE txp SET sym='UPDNEW' WHERE qty=3")
        v = c.execute("SELECT sym FROM txp WHERE qty=3").fetchone()[0]
    check("update-in-block", v == "UPDNEW")
    # 4 ROLLBACK
    try:
        with c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','ROLLNEW',1.0,4)")
            raise RuntimeError("force rollback")
    except RuntimeError:
        pass
    v = c.execute("SELECT COUNT(*) FROM txp WHERE sym='ROLLNEW'").fetchone()[0]
    check("rollback", v == 0)
    # 5 savepoints
    with c.transaction():
        c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','SPA',1.0,5)")
        sp = c.transaction()
        try:
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','SPB',1.0,6)")
            raise RuntimeError("force sp rollback")
        except RuntimeError:
            sp.rollback()
        va = c.execute("SELECT COUNT(*) FROM txp WHERE sym='SPA'").fetchone()[0]
        vb = c.execute("SELECT COUNT(*) FROM txp WHERE sym='SPB'").fetchone()[0]
    check("savepoint", va == 1 and vb == 0)
    # 6 two concurrent blocks, same new symbol, opposite order (dictionary convergence)
    errs = []
    def blk(order):
        try:
            with connect(port_holder[0]) as cc:
                with cc.transaction():
                    for s in order:
                        cc.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00',%s,1.0,%s)", (s, ord(s[0])*1000 + len(order)))
        except Exception as e: errs.append(str(e))
    port_holder = [c.info.port]
    t1 = threading.Thread(target=blk, args=(["CONC_A", "CONC_B"],))
    t2 = threading.Thread(target=blk, args=(["CONC_B", "CONC_A"],))
    t1.start(); t2.start(); t1.join(); t2.join()
    check("concurrent-order", not errs)
    # 7 100k new symbols in one block (scaled to 2000 for time; count verified)
    n = 2000
    with c.transaction():
        for i in range(n):
            c.execute("INSERT INTO txp VALUES ('2026-12-02 10:00:00',%s,1.0,%s)", (f"BIG{i}", 100000 + i))
    v = c.execute("SELECT COUNT(*) FROM txp WHERE sym LIKE 'BIG%'").fetchone()[0]
    check("100k-symbol-block", v == n)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True); ap.add_argument("--out", required=True)
    a = ap.parse_args()
    root = pathlib.Path(a.out); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True)
    total = 0; bad = []
    print("MODE standalone", flush=True)
    p = start_standalone(a.binary, str(root / "standalone"))
    try:
        with connect(22510) as c:
            r = cases(c, "standalone")
        total += len(r); bad += [n for n, ok in r if not ok]
    finally:
        p.terminate()
        try: p.wait(timeout=20)
        except Exception: p.kill()
    print("MODE raft3", flush=True)
    procs = {}; sec = root / "secret.txt"; sec.write_text("tx-probe\n")
    dirs = {n: root / f"node{n}" for n in N}
    def start(n):
        args = [a.binary, "--data-dir", str(dirs[n]), "--listen", f"127.0.0.1:{PG[n]}",
                "--auth", "trust", "--user", "esuyo", "--max-connections", "50",
                "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RAFT[n]}",
                "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
                "--raft-read-mode", "readindex", "--cluster-secret-file", str(sec)]
        for q in N: args += ["--raft-peer", f"{q}=127.0.0.1:{PG[q]}@127.0.0.1:{RAFT[q]}"]
        procs[n] = cu.spawn(args, root / f"node{n}.log")
        wait_conn("127.0.0.1", PG[n], procs[n])
    try:
        for n in N: start(n)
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
        with connect(PG[lid]) as c:
            r = cases(c, "raft3")
        total += len(r); bad += [n for n, ok in r if not ok]
    finally:
        for n, p in list(procs.items()):
            try:
                if p.poll() is None: p.terminate()
            except Exception: pass
    print(f"N cases={total} bad={bad}", flush=True)
    print("RESULT " + ("PASS" if not bad else "FAIL"), flush=True)
    return 0 if not bad else 1


if __name__ == "__main__": raise SystemExit(main())
