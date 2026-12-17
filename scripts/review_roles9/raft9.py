#!/usr/bin/env python3
"""Round-9 Raft: role DDL replication, leader kill mid-DDL, follower
restart, and R8-4 Raft path (follower .roles write failure injection).
Own ports PG 22121-22123, raft 22131-22133."""
import hashlib, json, os, random, shutil, signal, subprocess, sys, threading, time
import psycopg

ROOT = os.path.expanduser("~/bench/wt-review-roles8-srv")
BIN = ROOT + "/target/release/esuyo-server"
W = ROOT + "/run9/raft"
PG = {1: 22121, 2: 22122, 3: 22123}
RAFT = {1: 22131, 2: 22132, 3: 22133}
PW = "Role9!Passw0rd1"
BOOT = "bootpw"
out = {}


def connect(port, user="esuyo", password=BOOT, timeout=3):
    return psycopg.connect(host="127.0.0.1", port=port, user=user, dbname="esuyo",
                           autocommit=True, connect_timeout=timeout,
                           **({"password": password} if password is not None else {}))


def wait_tcp(port, proc, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        if proc.poll() is not None:
            raise RuntimeError("proc died port=%d rc=%s" % (port, proc.returncode))
        try:
            connect(port, timeout=1).close(); return
        except Exception:
            time.sleep(0.15)
    raise RuntimeError("port %d never up" % port)


def probe(port, user, sql="SELECT a FROM rt"):
    try:
        c = connect(port, user, PW)
        rows = c.execute(sql).fetchall()
        c.close()
        return ("ok", str(rows))
    except Exception as e:
        return ("err", (getattr(e, "sqlstate", None) or "?") + ":" + str(e).split("\n")[0][:80])


def do_write(sql, exclude=None, timeout=30):
    end = time.time() + timeout
    last = ""
    while time.time() < end:
        for nid in (1, 2, 3):
            if nid == exclude: continue
            try:
                c = connect(PG[nid], timeout=2)
                c.execute(sql); c.close()
                return nid
            except Exception as e:
                last = str(e)[:100]; time.sleep(0.05)
        time.sleep(0.2)
    raise RuntimeError("no leader accepted %r: %s" % (sql, last))


def start_node(nid, procs):
    args = [BIN, "--data-dir", W + "/node%d" % nid, "--listen", "127.0.0.1:%d" % PG[nid],
            "--auth", "scram", "--user", "esuyo", "--password-file", W + "/es_pw",
            "--raft-id", str(nid), "--raft-listen", "127.0.0.1:%d" % RAFT[nid],
            "--cluster-secret-file", W + "/secret.txt"]
    for pid in (1, 2, 3):
        args += ["--raft-peer", "%d=127.0.0.1:%d@127.0.0.1:%d" % (pid, PG[pid], RAFT[pid])]
    log = open(W + "/node%d.log" % nid, "ab")
    p = subprocess.Popen(["timeout", "1800"] + args, stdout=log, stderr=subprocess.STDOUT)
    procs[nid] = p
    wait_tcp(PG[nid], p)
    return p, log


def roles_hash(nid):
    f = W + "/node%d/.roles" % nid
    if not os.path.exists(f) or os.path.isdir(f):
        return None
    return hashlib.md5(open(f, "rb").read()).hexdigest()[:12]


def stop_all(procs, logs):
    for nid, p in list(procs.items()):
        try: p.terminate(); p.wait(timeout=8)
        except Exception:
            try: p.kill(); p.wait(timeout=5)
            except Exception: pass
    for l in logs: l.close()


def main():
    shutil.rmtree(W, ignore_errors=True)
    os.makedirs(W)
    open(W + "/secret.txt", "wb").write(b"roles9-raft-secret-0123456789")
    open(W + "/es_pw", "w").write(BOOT)
    procs, logs = {}, []
    try:
        for nid in (1, 2, 3):
            p, l = start_node(nid, procs); logs.append(l)
        leader = do_write("CREATE TABLE rt (a LONG)")
        out["initial_leader"] = leader
        for sql in ("INSERT INTO rt VALUES (1)",
                    "CREATE ROLE r_ok LOGIN PASSWORD '%s'" % PW,
                    "CREATE ROLE r_no LOGIN PASSWORD '%s'" % PW,
                    "GRANT SELECT ON rt TO r_ok", "GRANT SELECT ON rt TO r_no"):
            do_write(sql)
        time.sleep(1.5)
        out["before_kill"] = {r: probe(PG[leader], r) for r in ("r_ok", "r_no")}
        out["roles_md5_before"] = {n: roles_hash(n) for n in (1, 2, 3)}

        # leader kill mid-DDL
        mid = {}
        def ddl():
            try:
                c = connect(PG[leader], timeout=5)
                c.execute("CREATE ROLE r_mid LOGIN PASSWORD '%s'" % PW)
                c.execute("GRANT SELECT ON rt TO r_mid")
                c.close(); mid["result"] = "acked"
            except Exception as e:
                mid["result"] = "err:" + str(e)[:100]
        t = threading.Thread(target=ddl); t.start()
        time.sleep(random.random() * 0.03)
        procs[leader].kill(); procs[leader].wait(timeout=10)
        del procs[leader]; t.join(timeout=10)
        out["mid_ddl_kill"] = mid
        time.sleep(2)
        # find the new leader and add a fresh role; verify on every live node
        try:
            newleader = do_write("CREATE ROLE r_after LOGIN PASSWORD '%s'" % PW)
            out["new_leader"] = newleader
        except Exception as e:
            out["new_leader"] = "ERR " + str(e)[:100]
            newleader = None
        do_write("GRANT SELECT ON rt TO r_after")
        time.sleep(1.5)
        live = [n for n in (1, 2, 3) if n in procs]
        out["after_kill_logins"] = {n: probe(PG[n], "r_after") for n in live}

        # restart killed node
        p, l = start_node(leader, procs); logs.append(l)
        time.sleep(2)
        out["restarted_login"] = probe(PG[leader], "r_after")
        out["roles_md5_after_restart"] = {n: roles_hash(n) for n in (1, 2, 3)}

        # ---- R8-4 Raft path: follower with failing .roles write ----
        fol = [n for n in (1, 2, 3) if n != leader][0]
        rf = W + "/node%d/.roles" % fol
        # stop follower, replace .roles with a directory (write fails), restart
        procs[fol].terminate(); procs[fol].wait(timeout=8)
        if os.path.isfile(rf): os.remove(rf)
        os.makedirs(rf, exist_ok=True)
        p, l = start_node(fol, procs); logs.append(l)
        time.sleep(2)
        out["follower_bad_roles_start"] = ("ok" if fol in procs else "ERR")
        # role DDL on leader while follower's .roles write fails
        try:
            ld = do_write("CREATE ROLE r_badfile LOGIN PASSWORD '%s'" % PW)
            do_write("GRANT SELECT ON rt TO r_badfile")
            out["ddl_with_bad_follower_file"] = ld
        except Exception as e:
            out["ddl_with_bad_follower_file"] = "ERR " + str(e)[:120]
        time.sleep(2)
        out["bad_follower_login"] = probe(PG[fol], "r_badfile")
        out["leader_login_badfile"] = probe(PG[leader], "r_badfile")
        # restore follower .roles and restart -> file must be valid
        procs[fol].terminate(); procs[fol].wait(timeout=8)
        shutil.rmtree(rf, ignore_errors=True)
        p, l = start_node(fol, procs); logs.append(l)
        time.sleep(2)
        out["roles_md5_final"] = {n: roles_hash(n) for n in (1, 2, 3)}
        out["restored_login"] = probe(PG[fol], "r_badfile")
        # verify-data on all data dirs
        out["verify_data"] = {}
        for n in (1, 2, 3):
            vd = subprocess.run([BIN, "admin", "verify-data", W + "/node%d" % n],
                                capture_output=True, text=True, timeout=120)
            out["verify_data"][n] = vd.returncode
        print("RAFT", json.dumps(out), flush=True)
    finally:
        stop_all(procs, logs)
    json.dump(out, open(W + "/raft9.json", "w"), indent=1)


if __name__ == "__main__":
    main()
