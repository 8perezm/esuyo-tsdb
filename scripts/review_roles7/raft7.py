#!/usr/bin/env python3
"""Raft role-catalog replication + leader kill mid-DDL (roles7 STEP 3c).

3 esuyo-server SCRAM nodes (pg 21861-21863, raft 21871-21873), bootstrap
esuyo/bootpw. Commit GRANT/REVOKE on the leader, kill -9 the leader
mid-CREATE-ROLE, verify a new leader enforces exactly the committed
privileges, restart the killed node, and probe password logins for
every role on EVERY node. Kills only its own PIDs.
"""
from __future__ import annotations
import hashlib, json, os, random, shutil, signal, subprocess, sys, threading, time
import psycopg

W = os.path.expanduser("~/bench/wt-fix-roles7-srv")
BIN = W + "/target/release/esuyo-server"
ROOT = W + "/raft7"
PG = {1: 21861, 2: 21862, 3: 21863}
RAFT = {1: 21871, 2: 21872, 3: 21873}
SECRET = b"roles7-raft-secret"
PW = "Role7!Passw0rd1"
BOOT = "bootpw"


def connect(port, user="esuyo", password=None, timeout=3):
    kw = dict(host="127.0.0.1", port=port, user=user, dbname="esuyo",
              autocommit=True, connect_timeout=timeout)
    kw["password"] = password if password is not None else BOOT
    return psycopg.connect(**kw)


def wait_tcp(port, proc, timeout=25):
    end = time.time() + timeout
    while time.time() < end:
        if proc.poll() is not None:
            raise RuntimeError("process died port=%d rc=%s" % (port, proc.returncode))
        try:
            connect(port, timeout=1).close()
            return
        except Exception:
            time.sleep(0.15)
    raise RuntimeError("port %d never up" % port)


def probe(port, user, sql="SELECT a FROM rt", password=PW):
    try:
        c = connect(port, user, password=password)
        rows = c.execute(sql).fetchall()
        c.close()
        return ("ok", str(rows))
    except Exception as e:
        return ("err", (getattr(e, "sqlstate", None) or "?????") + ": " +
                str(e).split("\n")[0][:90])


def do_write(sql, exclude=None, timeout=30):
    end = time.time() + timeout
    last = ""
    while time.time() < end:
        for nid in (1, 2, 3):
            if nid == exclude:
                continue
            try:
                c = connect(PG[nid], timeout=2)
                c.execute(sql)
                c.close()
                return nid
            except Exception as e:
                last = str(e)[:120]
                time.sleep(0.05)
        time.sleep(0.2)
    raise RuntimeError("no leader accepted %r: %s" % (sql, last))


def start_node(nid, procs):
    args = [BIN, "--data-dir", os.path.join(ROOT, "node%d" % nid),
            "--listen", "127.0.0.1:%d" % PG[nid], "--auth", "scram",
            "--user", "esuyo", "--password-file", os.path.join(ROOT, "es_pw"),
            "--raft-id", str(nid), "--raft-listen", "127.0.0.1:%d" % RAFT[nid],
            "--cluster-secret-file", os.path.join(ROOT, "secret.txt")]
    for pid in (1, 2, 3):
        args += ["--raft-peer", "%d=127.0.0.1:%d@127.0.0.1:%d" % (pid, PG[pid], RAFT[pid])]
    log = open(os.path.join(ROOT, "node%d.log" % nid), "ab")
    p = subprocess.Popen(args, stdout=log, stderr=log)
    procs[nid] = p
    wait_tcp(PG[nid], p)
    return p


def roles_hash(nid):
    f = os.path.join(ROOT, "node%d" % nid, ".roles")
    if not os.path.exists(f):
        return None
    return hashlib.md5(open(f, "rb").read()).hexdigest()[:12]


def main():
    out = {}
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    open(os.path.join(ROOT, "secret.txt"), "wb").write(SECRET)
    open(os.path.join(ROOT, "es_pw"), "w").write(BOOT)
    procs = {}
    try:
        for nid in (1, 2, 3):
            start_node(nid, procs)

        leader = do_write("CREATE TABLE rt (a LONG)")
        out["initial_leader"] = leader
        lp = PG[leader]
        for sql in ("INSERT INTO rt VALUES (1)",
                    f"CREATE ROLE r_ok LOGIN PASSWORD '{PW}'",
                    f"CREATE ROLE r_no LOGIN PASSWORD '{PW}'",
                    f"CREATE ROLE r_rev LOGIN PASSWORD '{PW}'",
                    "GRANT SELECT ON rt TO r_ok", "GRANT SELECT ON rt TO r_rev",
                    "REVOKE SELECT ON rt FROM r_rev"):
            do_write(sql)
        time.sleep(1.0)
        out["before_kill"] = {r: probe(lp, r) for r in ("r_ok", "r_no", "r_rev")}
        out["roles_md5_before"] = {n: roles_hash(n) for n in (1, 2, 3)}

        # Kill the leader MID-DDL: CREATE ROLE raced with SIGKILL.
        mid = {}
        def ddl():
            try:
                c = connect(lp, timeout=5)
                c.execute(f"CREATE ROLE r_mid LOGIN PASSWORD '{PW}'")
                c.execute("GRANT SELECT ON rt TO r_mid")
                c.close()
                mid["result"] = "acked"
            except Exception as e:
                mid["result"] = "err:" + str(e)[:120]
        t = threading.Thread(target=ddl)
        t.start()
        time.sleep(random.random() * 0.03)
        os.kill(procs[leader].pid, signal.SIGKILL)
        procs[leader].wait(timeout=10)
        del procs[leader]
        t.join(timeout=10)
        out["mid_ddl_kill"] = mid

        newleader = None
        end = time.time() + 60
        while time.time() < end and newleader is None:
            for nid in (1, 2, 3):
                if nid == leader:
                    continue
                o = probe(PG[nid], "esuyo", "INSERT INTO rt VALUES (2) RETURNING a",
                          password=BOOT)
                if o[0] == "ok":
                    newleader = nid
                    break
            if newleader is None:
                time.sleep(0.3)
        out["new_leader"] = newleader
        if newleader is None:
            raise RuntimeError("no new leader after kill")
        np_ = PG[newleader]
        out["after_kill_newleader"] = {r: probe(np_, r)
                                       for r in ("r_ok", "r_no", "r_rev", "r_mid")}
        do_write(f"CREATE ROLE r_new LOGIN PASSWORD '{PW}'", exclude=leader)
        do_write("GRANT SELECT ON rt TO r_new", exclude=leader)
        out["new_leader_grant"] = probe(np_, "r_new")
        do_write("REVOKE SELECT ON rt FROM r_new", exclude=leader)
        out["new_leader_revoke"] = probe(np_, "r_new")
        time.sleep(1.0)

        # Restart the killed node; it must catch up and enforce identically.
        start_node(leader, procs)
        out["restarted_node"] = leader
        time.sleep(2.0)
        out["roles_md5_after_restart"] = {n: roles_hash(n) for n in (1, 2, 3)}
        # Password login + privilege probe for every role on EVERY node.
        expect = {"r_ok": "ok", "r_no": "err", "r_rev": "err", "r_new": "err"}
        per_node = {}
        mismatches = []
        for nid in (1, 2, 3):
            per_node[nid] = {}
            for r, want in expect.items():
                got = probe(PG[nid], r)
                per_node[nid][r] = got
                if got[0] != want:
                    mismatches.append(f"node{nid} {r}: want {want} got {got}")
        out["per_node_probes"] = per_node
        out["mismatches"] = mismatches
        out["mid_role_on_newleader"] = probe(np_, "r_mid")

        # Restart the CURRENT leader too: its stale/absent .roles must
        # be rewritten from the Raft log on rejoin (followers converge
        # byte-identically), with enforcement unchanged afterwards.
        p3 = procs[newleader]
        p3.terminate()
        p3.wait(timeout=10)
        del procs[newleader]
        time.sleep(1.0)
        start_node(newleader, procs)
        time.sleep(2.0)
        out["roles_md5_after_leader_restart"] = {n: roles_hash(n) for n in (1, 2, 3)}
        mism2 = []
        for nid in (1, 2, 3):
            for r, want in expect.items():
                got = probe(PG[nid], r)
                if got[0] != want:
                    mism2.append(f"node{nid} {r}: want {want} got {got}")
        out["mismatches_after_leader_restart"] = mism2
    except Exception as e:
        out["exception"] = type(e).__name__ + ": " + str(e)[:200]
    finally:
        for nid, p in list(procs.items()):
            try:
                if p.poll() is None:
                    p.terminate()
                    p.wait(timeout=10)
            except Exception:
                try:
                    p.kill()
                except Exception:
                    pass
    json.dump(out, open(os.path.join(ROOT, "result.json"), "w"), indent=1)
    print(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
