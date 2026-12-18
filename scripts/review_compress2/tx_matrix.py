#!/usr/bin/env python3
"""Tx visibility matrix (compress round 2, item 3).

Modes: standalone | manual | raft | pg (external PostgreSQL oracle).
Every case runs in a thread with a deadline; a hang dumps server
stacks (gdb + /proc) and fails the mode instead of hanging forever.
Checks live-dictionary files on esuyo modes (failed COMMIT /
ROLLBACK must leave the dict unchanged). Prints N.
"""
import argparse, os, pathlib, shutil, subprocess, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import chaos_util as cu
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--binary", default="/dev/shm/fixc2-target/debug/esuyo-server")
ap.add_argument("--out", required=True)
ap.add_argument("--mode", required=True, choices=["standalone", "manual", "raft", "pg"])
ap.add_argument("--pg-conn", default="host=127.0.0.1 port=22896 user=esuyo dbname=esuyo")
ap.add_argument("--port-base", type=int, default=22870)
ap.add_argument("--case-timeout", type=float, default=60.0)
a = ap.parse_args()
root = pathlib.Path(os.path.abspath(a.out))
if a.mode != "pg":
    shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True, exist_ok=True)
PB = a.port_base
procs = {}
results = []

def wait_conn(port, key, timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        p = procs.get(key)
        if p is not None and p.poll() is not None:
            raise SystemExit(f"server {key} exited {p.returncode}")
        try:
            psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close(); return
        except Exception: time.sleep(0.2)
    raise SystemExit("server never listened")

def connect(port=None):
    if a.mode == "pg":
        return psycopg.connect(a.pg_conn, autocommit=True)
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)

def dump_stacks(label):
    if a.mode == "pg": return
    print(f"=== STACK DUMP {label} ===", flush=True)
    for node, p in procs.items():
        print(f"-- node {node} pid {p.pid} --", flush=True)
        try:
            r = subprocess.run(["gdb", "-batch", "-ex", "set pagination off", "-ex", "thread apply all bt 20",
                                "-p", str(p.pid)], capture_output=True, text=True, timeout=90)
            print(r.stdout[-10000:], flush=True)
        except Exception as e:
            print(f"  gdb err {e}", flush=True)

def run_case(name, fn, timeout=None):
    timeout = timeout or a.case_timeout
    box = {}
    def target():
        try: box["v"] = fn()
        except Exception as e: box["e"] = f"{type(e).__name__}: {e}"
    t = threading.Thread(target=target, daemon=True)
    t0 = time.time(); t.start(); t.join(timeout)
    dt = time.time() - t0
    if t.is_alive():
        print(f"CASE {name}: HUNG after {dt:.0f}s", flush=True)
        dump_stacks(name)
        results.append((name, "HUNG", f">{timeout:.0f}s")); return False
    if "e" in box:
        print(f"CASE {name}: ERROR {box['e']}", flush=True)
        results.append((name, "ERROR", box["e"])); return False
    ok, detail = box["v"]
    print(f"CASE {name}: {'OK' if ok else 'FAIL'} ({detail}) [{dt:.1f}s]", flush=True)
    results.append((name, "OK" if ok else "FAIL", detail))
    return ok

def dict_text(node):
    if a.mode == "pg": return ""
    for cand in [root / f"node{node}" / "sym", root / "standalone" / "sym"]:
        if cand.is_file(): return cand.read_text(errors="replace")
    return ""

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

def start_nodes():
    if a.mode == "pg": return None
    if a.mode == "standalone":
        d = root / "standalone"; d.mkdir(parents=True, exist_ok=True)
        procs[0] = cu.spawn([a.binary, "--data-dir", str(d), "--listen", f"127.0.0.1:{PB}", "--auth", "trust",
                             "--user", "esuyo", "--max-connections", "50"], root / "node0.log")
        wait_conn(PB, 0); return PB
    if a.mode == "manual":
        sec = root / "secret.txt"; sec.write_text("tx-matrix-manual\n")
        procs[1] = cu.spawn([a.binary, "--data-dir", str(root / "node1"), "--listen", f"127.0.0.1:{PB}",
                             "--auth", "trust", "--user", "esuyo", "--max-connections", "50",
                             "--role", "leader", "--repl-listen", f"127.0.0.1:{PB+20}",
                             "--cluster-secret-file", str(sec), "--node-id", "ml1", "--ack-mode", "replicas=1"], root / "node1.log")
        wait_conn(PB, 1)
        procs[2] = cu.spawn([a.binary, "--data-dir", str(root / "node2"), "--listen", f"127.0.0.1:{PB+1}",
                             "--auth", "trust", "--user", "esuyo", "--max-connections", "50",
                             "--role", "replica", "--repl-listen", f"127.0.0.1:{PB+21}",
                             "--follow", f"127.0.0.1:{PB+20}", "--cluster-secret-file", str(sec),
                             "--node-id", "mr1", "--ack-mode", "replicas=1"], root / "node2.log")
        wait_conn(PB + 1, 2); time.sleep(2); return PB
    # raft
    sec = root / "secret.txt"; sec.write_text("tx-matrix-raft\n")
    N = (1, 2, 3); PG = {n: PB + n for n in N}; RAFT = {n: PB + 10 + n for n in N}
    for n in N:
        args = [a.binary, "--data-dir", str(root / f"node{n}"), "--listen", f"127.0.0.1:{PG[n]}",
                "--auth", "trust", "--user", "esuyo", "--max-connections", "50",
                "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RAFT[n]}",
                "--raft-election-timeout-ms", "3000-6000", "--raft-heartbeat-ms", "500",
                "--raft-read-mode", "readindex", "--cluster-secret-file", str(sec)]
        for q in N: args += ["--raft-peer", f"{q}=127.0.0.1:{PG[q]}@127.0.0.1:{RAFT[q]}"]
        procs[n] = cu.spawn(args, root / f"node{n}.log"); wait_conn(PG[n], n)
    lid = None; end = time.time() + 120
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

def q1(c, sql, params=None):
    r = c.execute(sql, params or ()).fetchone()
    if not r: return None
    v = r[0]
    return v.decode() if isinstance(v, (bytes, bytearray)) else v

def main():
    port = start_nodes()
    leader_node = 1 if a.mode in ("manual", "raft") else 0
    def fresh():
        c = connect(port); return c
    def setup():
        with fresh() as c:
            if a.mode == "pg":
                c.execute("DROP TABLE IF EXISTS txp")
                c.execute("CREATE TABLE txp (ts TIMESTAMP, sym TEXT, px DOUBLE PRECISION, qty BIGINT)")
            else:
                c.execute("CREATE TABLE IF NOT EXISTS txp (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
                c.execute("DELETE FROM txp")
        return (True, "setup")
    run_case("setup", setup)

    def ryw():
        with fresh() as c, c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','RYWNEW',1.0,1)")
            v = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='RYWNEW'")
        with fresh() as c: v2 = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='RYWNEW'")
        return (v == 1 and v2 == 1, f"in={v} after={v2}")
    run_case("read-your-writes", ryw)

    def ret_ins():
        with fresh() as c, c.transaction():
            v = q1(c, "INSERT INTO txp VALUES ('2026-12-01 10:00:00','RETNEW',1.0,2) RETURNING sym")
        return (v == "RETNEW", f"{v}")
    run_case("returning-insert", ret_ins)

    def upd_staged():
        with fresh() as c, c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','UPD0',1.0,3)")
            c.execute("UPDATE txp SET sym='UPDNEW' WHERE qty=3")
            v = q1(c, "SELECT sym FROM txp WHERE qty=3")
            n_new = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='UPDNEW'")
            n_old = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='UPD0'")
        with fresh() as c: v2 = q1(c, "SELECT sym FROM txp WHERE qty=3")
        return (v == "UPDNEW" and v2 == "UPDNEW" and n_new == 1 and n_old == 0, f"in={v} after={v2} new={n_new} old={n_old}")
    run_case("update-staged-in-block", upd_staged)

    def upd_ret():
        with fresh() as c, c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','UPR0',1.0,7)")
            v = q1(c, "UPDATE txp SET sym='UPRNEW' WHERE qty=7 RETURNING sym")
            v_in = q1(c, "SELECT sym FROM txp WHERE qty=7")
        return (v == "UPRNEW" and v_in == "UPRNEW", f"ret={v} in={v_in}")
    run_case("update-returning-staged", upd_ret)

    def upd_committed_rb():
        with fresh() as c:
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','BASE9',1.0,9)")
        try:
            with fresh() as c, c.transaction():
                c.execute("UPDATE txp SET sym='TMP9' WHERE qty=9")
                v_in = q1(c, "SELECT sym FROM txp WHERE qty=9")
                raise RuntimeError("rollback")
        except RuntimeError: pass
        with fresh() as c: v_after = q1(c, "SELECT sym FROM txp WHERE qty=9")
        return (v_in == "TMP9" and v_after == "BASE9", f"in={v_in} after_rollback={v_after}")
    run_case("update-committed-rollback", upd_committed_rb)

    def del_staged():
        with fresh() as c, c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','DELME',1.0,10)")
            c.execute("DELETE FROM txp WHERE qty=10")
            v = q1(c, "SELECT COUNT(*) FROM txp WHERE qty=10")
        with fresh() as c: v2 = q1(c, "SELECT COUNT(*) FROM txp WHERE qty=10")
        return (v == 0 and v2 == 0, f"in={v} after={v2}")
    run_case("delete-staged-in-block", del_staged)

    def rollback_insert():
        try:
            with fresh() as c, c.transaction():
                c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','ROLLNEW',1.0,4)")
                raise RuntimeError("rollback")
        except RuntimeError: pass
        with fresh() as c: v = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='ROLLNEW'")
        d = dict_text(leader_node)
        in_dict = "ROLLNEW" in d.splitlines()
        return (v == 0 and not in_dict, f"count={v} in_live_dict={in_dict}")
    run_case("rollback-insert-dict-clean", rollback_insert)

    def savepoint():
        with fresh() as c, c.transaction():
            c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','SPA',1.0,5)")
            try:
                with c.transaction():
                    c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','SPB',1.0,6)")
                    raise RuntimeError("sp rollback")
            except RuntimeError: pass
            va = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='SPA'")
            vb = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='SPB'")
        return (va == 1 and vb == 0, f"SPA={va} SPB={vb}")
    run_case("savepoint-rollback", savepoint)

    def savepoint_update():
        with fresh() as c, c.transaction():
            c.execute("UPDATE txp SET sym='SPUPD' WHERE qty=9")
            try:
                with c.transaction():
                    c.execute("UPDATE txp SET sym='SPUPD2' WHERE qty=9")
                    raise RuntimeError("sp rollback")
            except RuntimeError: pass
            v = q1(c, "SELECT sym FROM txp WHERE qty=9")
        with fresh() as c: v2 = q1(c, "SELECT sym FROM txp WHERE qty=9")
        return (v == "SPUPD" and v2 == "SPUPD", f"in={v} after={v2}")
    run_case("savepoint-update-rollback", savepoint_update)

    def failed_commit():
        err = None
        try:
            with fresh() as c, c.transaction():
                c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','FAILNEW',1.0,11)")
                try:
                    c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','FAILX',1.0,'notanumber')")
                except Exception as e:
                    err = type(e).__name__
        except Exception as e:
            err = f"exit:{type(e).__name__}:{e}"
        with fresh() as c: v = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='FAILNEW'")
        d = dict_text(leader_node)
        in_dict = "FAILNEW" in d.splitlines()
        return (v == 0 and not in_dict, f"count={v} in_live_dict={in_dict} err={err}")
    run_case("failed-commit-dict-unchanged", failed_commit)

    def concurrent():
        errs = []
        def blk(order, qty):
            try:
                with connect(port) as cc, cc.transaction():
                    for s in order:
                        cc.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00',%s,1.0,%s)", (s, qty))
            except Exception as e: errs.append(str(e))
        t1 = threading.Thread(target=blk, args=(["CONC_A", "CONC_B"], 21))
        t2 = threading.Thread(target=blk, args=(["CONC_B", "CONC_A"], 22))
        t1.start(); t2.start(); t1.join(55); t2.join(55)
        alive = t1.is_alive() or t2.is_alive()
        with fresh() as c:
            va = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='CONC_A'")
            vb = q1(c, "SELECT COUNT(*) FROM txp WHERE sym='CONC_B'")
        d_lines = dict_text(leader_node).splitlines()
        dup = d_lines.count("CONC_A") > 1 or d_lines.count("CONC_B") > 1
        return (not alive and not errs and va == 2 and vb == 2 and not dup,
                f"alive={alive} errs={errs} A={va} B={vb} dup_in_dict={dup}")
    run_case("concurrent-opposite-order", concurrent)

    def big_block():
        nonlocal port
        n = 100000; chunk = 5000
        last_err = None
        for attempt in range(3):
            try:
                with fresh() as c, c.transaction():
                    for base in range(0, n, chunk):
                        vals = ",".join(f"('2026-12-02 10:00:00','BIG100K_{i}',1.0,{200000+i})" for i in range(base, base+chunk))
                        c.execute(f"INSERT INTO txp VALUES {vals}")
                    v_in = q1(c, "SELECT COUNT(*) FROM txp WHERE sym LIKE 'BIG100K_%%'")
                with fresh() as c: v = q1(c, "SELECT COUNT(*) FROM txp WHERE sym LIKE 'BIG100K_%%'")
                return (v_in == n and v == n, f"in={v_in} after={v} attempt={attempt}")
            except Exception as e:
                last_err = e
                if a.mode != "raft":
                    raise
                # Leader may have changed under the huge commit
                # (debug followers apply slowly): re-resolve, clean
                # any partial commit, retry.
                sec = root / "secret.txt"; found = None
                for nn in (1, 2, 3):
                    try:
                        o = subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{PB+10+nn}", "status",
                                            "--cluster-secret-file", str(sec)], capture_output=True, text=True, timeout=10).stdout
                        if "raft_state=leader" in o: found = PB + nn; break
                    except Exception: pass
                if found is None: raise
                port = found
                print(f"  big_block retry {attempt}: new leader port={port} err={e}", flush=True)
                time.sleep(3)
                with fresh() as c:
                    c.execute("DELETE FROM txp WHERE sym LIKE 'BIG100K_%%'")
        raise last_err
    run_case("100k-symbols-one-block", big_block, timeout=300)

    def big_rollback():
        n = 20000; chunk = 5000
        try:
            with fresh() as c, c.transaction():
                for base in range(0, n, chunk):
                    vals = ",".join(f"('2026-12-03 10:00:00','RB_{i}',1.0,{400000+i})" for i in range(base, base+chunk))
                    c.execute(f"INSERT INTO txp VALUES {vals}")
                raise RuntimeError("rollback big")
        except RuntimeError: pass
        with fresh() as c: v = q1(c, "SELECT COUNT(*) FROM txp WHERE sym LIKE 'RB_%%'")
        d = dict_text(leader_node)
        leaked = ("RB_0" in d.splitlines()) or ("RB_19999" in d.splitlines())
        return (v == 0 and not leaked, f"count={v} leaked_in_dict={leaked}")
    run_case("big-rollback-dict-clean", big_rollback, timeout=300)

    # Node-identical checks (esuyo replicated modes)
    if a.mode in ("manual", "raft"):
        nodes = [1, 2] if a.mode == "manual" else [1, 2, 3]
        def identical():
            time.sleep(3)
            dicts = {n: dict_text(n) for n in nodes}
            same = len(set(dicts.values())) == 1
            counts = {}
            for n in nodes:
                p = PB if (a.mode == "manual" and n == 1) else (PB + n if a.mode == "raft" else PB + 1)
                with connect(p) as c:
                    counts[n] = c.execute("SELECT COUNT(*), COALESCE(SUM(qty),0) FROM txp").fetchone()
            csame = len({str(v) for v in counts.values()}) == 1
            return (same and csame, f"dict_same={same} counts={counts}")
        run_case("nodes-identical-dict-counts", identical, timeout=180)

    bad = [r for r in results if r[1] != "OK"]
    print(f"N cases={len(results)} bad={[b[0]+':'+b[1] for b in bad]}", flush=True)
    print("RESULT " + ("PASS" if not bad else "FAIL"), flush=True)
    cleanup()
    return 0 if not bad else 1

if __name__ == "__main__":
    try: raise SystemExit(main())
    finally: cleanup()
