"""Raft failover of the role catalog: commit GRANT/REVOKE on the leader,
SIGKILL it, then verify the newly elected leader enforces exactly the
committed privileges (never more).

3 esuyo-server Raft nodes + a gateway, loopback ports 19971-19983.
Kills only its own PIDs. Run:
  PYTHONPATH=$HOME/bench/pyclient timeout 180 python3 raft_role_failover.py
"""
from __future__ import annotations
import json, os, shutil, signal, subprocess, sys, time
import psycopg

W = os.path.expanduser("~/bench/wt-review-roles4-srv")
BIN = W + "/target/release/esuyo-server"
GWBIN = W + "/target/release/esuyo-gateway"
ROOT = W + "/raft3"
PG = {1: 19971, 2: 19972, 3: 19973}
RAFT = {1: 19981, 2: 19982, 3: 19983}
SECRET = b"roles3-raft-secret"


def wait_tcp(port, proc, timeout=20):
    end = time.time() + timeout
    while time.time() < end:
        if proc.poll() is not None:
            raise RuntimeError("process died port=%d rc=%s" % (port, proc.returncode))
        try:
            c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                                dbname="esuyo", connect_timeout=1)
            c.close(); return
        except Exception:
            time.sleep(0.15)
    raise RuntimeError("port %d never up" % port)


def connect(port, user="esuyo", password=None, timeout=3):
    kw = dict(host="127.0.0.1", port=port, user=user, dbname="esuyo",
              autocommit=True, connect_timeout=timeout)
    if password:
        kw["password"] = password
    return psycopg.connect(**kw)


def probe(port, user, sql="SELECT a FROM rt"):
    try:
        c = connect(port, user)
        rows = c.execute(sql).fetchall()
        c.close()
        return ("ok", str(rows))
    except Exception as e:
        return ("err", (e.sqlstate or "?????") + ": " + str(e).split("\n")[0][:90])


def do_write(sql, exclude=None, timeout=30):
    """Execute a write on whichever node currently accepts it (the leader)."""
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


def main():
    out = {}
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    open(os.path.join(ROOT, "secret.txt"), "wb").write(SECRET)
    procs = {}
    try:
        for nid in (1, 2, 3):
            args = [BIN, "--data-dir", os.path.join(ROOT, "node%d" % nid),
                    "--listen", "127.0.0.1:%d" % PG[nid], "--auth", "trust",
                    "--raft-id", str(nid), "--raft-listen", "127.0.0.1:%d" % RAFT[nid],
                    "--cluster-secret-file", os.path.join(ROOT, "secret.txt")]
            for pid in (1, 2, 3):
                args += ["--raft-peer", "%d=127.0.0.1:%d@127.0.0.1:%d" % (pid, PG[pid], RAFT[pid])]
            log = open(os.path.join(ROOT, "node%d.log" % nid), "ab")
            p = subprocess.Popen(args, stdout=log, stderr=log)
            procs[nid] = p
            wait_tcp(PG[nid], p)

        # Set up through whichever node currently accepts writes.
        leader = do_write("CREATE TABLE rt (a LONG)")
        out["initial_leader"] = leader
        lp = PG[leader]
        for sql in ("INSERT INTO rt VALUES (1)",
                    "CREATE ROLE r_ok LOGIN", "CREATE ROLE r_no LOGIN",
                    "CREATE ROLE r_rev LOGIN",
                    "GRANT SELECT ON rt TO r_ok", "GRANT SELECT ON rt TO r_rev",
                    "REVOKE SELECT ON rt FROM r_rev"):
            do_write(sql)
        time.sleep(1.0)  # let the catalog commit replicate
        out["before_kill"] = {
            "r_ok": probe(lp, "r_ok"),
            "r_no": probe(lp, "r_no"),
            "r_rev": probe(lp, "r_rev"),
        }

        # SIGKILL the leader.
        os.kill(procs[leader].pid, signal.SIGKILL)
        procs[leader].wait(timeout=10)
        del procs[leader]

        # Wait for a new leader (writable) among the survivors.
        newleader = None
        end = time.time() + 60
        while time.time() < end and newleader is None:
            for nid in (1, 2, 3):
                if nid == leader:
                    continue
                o = probe(PG[nid], "esuyo", "INSERT INTO rt VALUES (2) RETURNING a")
                if o[0] == "ok":
                    newleader = nid; break
            if newleader is None:
                time.sleep(0.3)
        out["new_leader"] = newleader
        if newleader is None:
            raise RuntimeError("no new leader after kill")
        np = PG[newleader]
        out["after_kill"] = {
            "r_ok": probe(np, "r_ok"),
            "r_no": probe(np, "r_no"),
            "r_rev": probe(np, "r_rev"),
        }
        # New leader must enforce a fresh GRANT/REVOKE too.
        do_write("CREATE ROLE r_new LOGIN", exclude=leader)
        do_write("GRANT SELECT ON rt TO r_new", exclude=leader)
        out["new_leader_grant"] = probe(np, "r_new")
        do_write("REVOKE SELECT ON rt FROM r_new", exclude=leader)
        out["new_leader_revoke"] = probe(np, "r_new")
    except Exception as e:
        out["exception"] = type(e).__name__ + ": " + str(e)[:200]
    finally:
        for nid, p in list(procs.items()):
            try:
                if p.poll() is None:
                    p.terminate(); p.wait(timeout=10)
            except Exception:
                try: p.kill()
                except Exception: pass
    json.dump(out, open(os.path.join(ROOT, "result.json"), "w"), indent=1)
    print(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())

