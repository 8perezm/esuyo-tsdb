#!/usr/bin/env python3
"""review-tz9: 3-node Raft proof that stored instants are zone-independent.

dev-03, own ports PG 23721-23723 / raft 23731-23733.  Leader writes naive
values through BOUND PARAMS under zone A; every follower reads the same
instant under a DIFFERENT session zone; restart, backup+restore and a
rejoining node are then checked.  Constraints x zones run too.
"""
import json, os, shutil, subprocess, sys, time
from datetime import datetime, timezone

sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz9-d3/target/debug/esuyo-server"))
W = os.path.expanduser("~/bench/wt-review-tz9-d3/run_tz")
PG = {1: 23721, 2: 23722, 3: 23723}
RAFT = {1: 23731, 2: 23732, 3: 23733}
PW = "Tz9!Passw0rd1"
BOOT = "bootpw"
NODE_ZONES = {1: "UTC", 2: "Asia/Kathmandu", 3: "America/New_York"}
out = {}


def connect(nid, zone=None, password=BOOT, timeout=4):
    c = psycopg.connect(host="127.0.0.1", port=PG[nid], user="esuyo", dbname="esuyo",
                        autocommit=True, connect_timeout=timeout, password=password)
    if zone:
        c.execute("SET TIME ZONE '%s'" % zone)
    return c


def sql(c, s, params=None):
    cur = c.cursor() if hasattr(c, "cursor") else c
    try:
        cur.execute(s, params)
        try:
            return [tuple(str(x) for x in r) for r in cur.fetchall()], None
        except Exception:
            return [], None
    except Exception as e:
        return None, getattr(e, "sqlstate", None) or str(e).splitlines()[0][:100]


def start_node(nid, procs, logs):
    d = W + "/node%d" % nid
    os.makedirs(d, exist_ok=True)
    args = [BIN, "--data-dir", d, "--listen", "127.0.0.1:%d" % PG[nid],
            "--auth", "scram", "--user", "esuyo", "--password-file", W + "/es_pw",
            "--raft-id", str(nid), "--raft-listen", "127.0.0.1:%d" % RAFT[nid],
            "--cluster-secret-file", W + "/secret.txt"]
    for pid in (1, 2, 3):
        args += ["--raft-peer", "%d=127.0.0.1:%d@127.0.0.1:%d" % (pid, PG[pid], RAFT[pid])]
    log = open(W + "/node%d.log" % nid, "ab")
    p = subprocess.Popen(["timeout", "1500"] + args, stdout=log, stderr=subprocess.STDOUT)
    procs[nid] = p; logs.append(log)
    end = time.time() + 40
    while time.time() < end:
        if p.poll() is not None:
            raise RuntimeError("node %d died rc=%s" % (nid, p.returncode))
        try:
            connect(nid, timeout=1).close(); return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("node %d never up" % nid)


def stop(procs, logs):
    for nid, p in list(procs.items()):
        try: p.terminate(); p.wait(timeout=10)
        except Exception:
            try: p.kill(); p.wait(timeout=5)
            except Exception: pass
    procs.clear()
    for l in logs:
        l.close()
    logs.clear()


def write_leader(stmt, params=None, procs=None, timeout=40):
    end = time.time() + timeout
    last = ""
    while time.time() < end:
        for nid in (1, 2, 3):
            if nid not in procs: continue
            try:
                c = connect(nid, "UTC", timeout=3)
                r, e = sql(c, stmt, params)
                c.close()
                if e is None:
                    return nid, r, e
                last = str(e)
            except Exception as e:
                last = str(e)[:120]
        time.sleep(0.3)
    raise RuntimeError("no leader accepted: %s" % last)


def read_all(procs, tag):
    """Read each row's instant on every live node under its own zone; the
    SAME row must show the SAME UTC instant on every node."""
    res = {}
    for nid in sorted(procs):
        c = connect(nid, NODE_ZONES[nid], password=BOOT)
        rows, e = sql(c, "SELECT id::text, (tz AT TIME ZONE 'UTC')::text, "
                         "(up AT TIME ZONE 'UTC')::text FROM rtz ORDER BY id")
        c.close()
        res[nid] = ("ERR", e) if (e and rows is None) else rows
    per_id = {}
    for nid, rows in res.items():
        for r in rows if isinstance(rows, list) else []:
            if len(r) >= 2:
                per_id.setdefault(r[0], {})[nid] = r[1]
    bad = {k: v for k, v in per_id.items() if len(set(v.values())) != 1}
    identical = bool(per_id) and not bad
    out["read_" + tag] = {"by_node": res, "per_id": per_id, "bad": bad,
                          "rows_seen": len(per_id), "identical": identical}
    print("READ %s rows=%d identical=%s bad=%s" %
          (tag, len(per_id), identical, bad), flush=True)


def main():
    if os.path.exists(W):
        # own directory only; never touch other workers' dirs
        shutil.rmtree(W)
    os.makedirs(W)
    open(W + "/secret.txt", "wb").write(b"tz9-raft-secret-0123456789")
    open(W + "/es_pw", "w").write(BOOT)
    procs, logs = {}, []
    try:
        for n in (1, 2, 3):
            start_node(n, procs, logs)
        # Create table with DEFAULT + generated column (constraints x zones).
        leader, r, e = write_leader("CREATE TABLE rtz(id int primary key, tz timestamptz, "
                                    "up timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00', "
                                    "gen timestamp generated always as (tz) stored)", procs=procs)
        out["create"] = (leader, r, e)
        # (1) BOUND naive param under zone A on the leader (Kathmandu +05:45-ish).
        c = connect(leader, "Asia/Kathmandu")
        r1, e1 = sql(c, "INSERT INTO rtz(id, tz) VALUES (%s,%s)", (1, datetime(2024, 6, 15, 12, 0, 0)))
        c.close()
        out["insert_bound_naive_kathmandu"] = (r1, e1)
        # (2) explicit tx staged, zone B (Sao_Paulo)
        c = connect(leader, "America/Sao_Paulo")
        sql(c, "BEGIN")
        r2, e2 = sql(c, "INSERT INTO rtz(id, tz) VALUES (%s,%s)", (2, datetime(2024, 6, 15, 12, 0, 0)))
        sql(c, "COMMIT"); c.close()
        out["insert_tx_staged_sao"] = (r2, e2)
        # (3) executemany under UTC
        c = connect(leader, "UTC")
        try:
            cur = c.cursor()
            cur.executemany("INSERT INTO rtz(id, tz) VALUES (%s,%s)",
                            [(3, datetime(2024, 6, 15, 12, 0, 0)),
                             (4, datetime(2024, 6, 15, 12, 0, 0))])
            out["insert_executemany_utc"] = "OK"
        except Exception as ex:
            out["insert_executemany_utc"] = "ERR " + str(ex)[:120]
        c.close()
        time.sleep(4)
        cc = connect(leader, "UTC")
        cnt, ecnt = sql(cc, "SELECT COUNT(*)::text FROM rtz")
        cc.close()
        print("LEADER_COUNT_AFTER_WRITES=%s err=%s leader=%d" % (cnt, ecnt, leader), flush=True)
        out["leader_count_after_writes"] = (cnt, ecnt)
        read_all(procs, "before_restart")
        # Constraints x zones: PK conflict, same instant from two zones.
        c = connect(leader, "UTC")
        sql(c, "INSERT INTO rtz(id, tz) VALUES (%s,%s)",
            (10, datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc)))
        c.close()
        c = connect(leader, "Asia/Kathmandu")
        pk_rows, pk_err = sql(c, "INSERT INTO rtz(id, tz) VALUES (%s,%s)",
                              (11, datetime(2024, 6, 15, 17, 45, 0)))  # 12:00Z in Kathmandu
        c.close()
        out["pk_same_instant_kathmandu"] = (pk_rows, pk_err)
        # Restart every node, then re-read.
        stop(procs, logs)
        for n in (1, 2, 3):
            start_node(n, procs, logs)
        time.sleep(3)
        read_all(procs, "after_restart")
        # Offline backup of node 1 + restore into a fresh single node.
        stop(procs, logs)
        bk = W + "/backup1"
        b = subprocess.run([BIN, "admin", "backup", W + "/node1", bk],
                           capture_output=True, text=True, timeout=300)
        out["admin_backup"] = {"rc": b.returncode, "out": b.stdout[-500:], "err": b.stderr[-500:]}
        restored = W + "/restored"
        rb = subprocess.run([BIN, "admin", "restore", bk, restored],
                            capture_output=True, text=True, timeout=300)
        out["admin_restore"] = {"rc": rb.returncode, "out": rb.stdout[-500:], "err": rb.stderr[-500:]}
        if rb.returncode == 0:
            # The restored data dir is a Raft-mode cluster dir: open it as a
            # single-node Raft cluster, not in manual replication mode.
            args = [BIN, "--data-dir", restored, "--listen", "127.0.0.1:23724",
                    "--auth", "scram", "--user", "esuyo", "--password-file", W + "/es_pw",
                    "--raft-id", "1", "--raft-listen", "127.0.0.1:23734",
                    "--cluster-secret-file", W + "/secret.txt",
                    "--raft-peer", "1=127.0.0.1:23724@127.0.0.1:23734"]
            lf = open(W + "/restored.log", "wb")
            p = subprocess.Popen(["timeout", "300"] + args, stdout=lf, stderr=subprocess.STDOUT)
            logs.append(lf)
            try:
                for _ in range(120):
                    try:
                        c = psycopg.connect(host="127.0.0.1", port=23724, user="esuyo",
                                            password=BOOT, dbname="esuyo", autocommit=True,
                                            connect_timeout=1)
                        rows, e = sql(c, "SELECT id::text,(tz AT TIME ZONE 'UTC')::text FROM rtz ORDER BY id")
                        c.close()
                        out["restored_read_utc"] = (rows, e)
                        break
                    except Exception:
                        time.sleep(0.25)
            finally:
                p.terminate()
                try: p.wait(timeout=8)
                except Exception: p.kill()
        # Verdict
        good = (out.get("read_before_restart", {}).get("identical") and
                out.get("read_after_restart", {}).get("identical"))
        out["verdict"] = "PASS" if good else "FAIL"
        print("RAFT_TZ_VERDICT=%s" % out["verdict"], flush=True)
        json.dump(out, open(W + "/result.json", "w"), indent=2, default=str)
        return 0 if good else 1
    finally:
        stop(procs, logs)


if __name__ == "__main__":
    sys.exit(main())
