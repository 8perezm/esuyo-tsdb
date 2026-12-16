"""H1 race attack: concurrent writers vs ALTER ADD CONSTRAINT / SET NOT NULL
/ ADD COLUMN generated, in three modes (standalone, manual replication with a
follower at --ack-mode replicas=1, and a 3-node Raft cluster).

For every round a fresh table is preloaded, 24 writer connections mix INSERT
(single/multi), COPY, UPSERT and UPDATE — including deliberately violating
rows — while an ALTER runs.  Invariant checked afterwards:

  * if the ALTER reported success, a full scan on EVERY node must show zero
    rows violating the newly published constraint;
  * data (count, distinct ids, checksum) must be identical on every node
    after convergence.

Also supports kill -9 of a node at random points during the ALTER and a Raft
leader change mid-ALTER.  Usage:

  python3 race2.py --mode standalone --rounds 300 --kills 200
  python3 race2.py --mode manual --rounds 300 --kills 200
  python3 race2.py --mode raft --rounds 300 --kills 40 --leader-change 1
"""
import argparse
import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
import uuid

from common import es_port

BIN = os.environ.get(
    "ESUYO_BIN",
    os.path.expanduser("~/bench/wt-review-constraints2-srv/target/debug/esuyo-server"),
)
WORK = os.environ.get(
    "RC2_WORK", os.path.expanduser("~/bench/wt-review-constraints2-srv/racework")
)
PORTS = {
    "standalone": {"only": (19670, None, None)},
    "manual": {"leader": (19671, 19672, None), "r1": (19673, 19674, None)},
    "raft": {"n1": (19675, None, 19678), "n2": (19676, None, 19679),
             "n3": (19677, None, 19680)},
}


class Node:
    def __init__(self, name, pg, repl, raft, work):
        self.name = name
        self.pg = pg
        self.repl = repl
        self.raft = raft
        self.work = work
        self.data = os.path.join(work, "d-" + name)
        self.log = os.path.join(work, name + ".log")
        self.proc = None

    def conn(self, autocommit=True, timeout=10):
        import psycopg
        return psycopg.connect(host="127.0.0.1", port=self.pg, user="esuyo",
                               dbname="esuyo", autocommit=autocommit,
                               connect_timeout=timeout)


class Cluster:
    def __init__(self, mode, round_tag):
        self.mode = mode
        self.work = os.path.join(WORK, mode + "-" + round_tag)
        os.makedirs(self.work, exist_ok=True)
        self.secret = os.path.join(self.work, "secret")
        with open(self.secret, "w") as f:
            f.write("review-constraints2-cluster-secret\n")
        self.nodes = {}
        for name, (pg, repl, raft) in PORTS[mode].items():
            self.nodes[name] = Node(name, pg, repl, raft, self.work)

    def writable(self):
        if self.mode == "manual":
            return self.nodes["leader"]
        if self.mode == "raft":
            # discovered by probing "SELECT ..." write eligibility; default n1
            return self.nodes.get(self.leader_name, self.nodes["n1"])
        return self.nodes["only"]

    def args(self, n):
        a = [BIN, "--data-dir", n.data, "--listen", "127.0.0.1:%d" % n.pg,
             "--auth", "trust", "--user", "esuyo", "--max-connections", "300",
             "--cluster-secret-file", self.secret, "--wal-sync", "batch"]
        if self.mode == "raft":
            a += ["--raft-read-mode", "readindex", "--raft-id", n.name[1:],
                  "--raft-listen", "127.0.0.1:%d" % n.raft,
                  "--raft-election-timeout-ms", "800-1600",
                  "--raft-heartbeat-ms", "150"]
            for i in (1, 2, 3):
                a += ["--raft-peer",
                      "%d=127.0.0.1:%d@127.0.0.1:%d" % (i, self.nodes["n%d" % i].pg, self.nodes["n%d" % i].raft)]
        elif self.mode == "manual":
            a += ["--role", n.role, "--repl-listen", "127.0.0.1:%d" % n.repl,
                  "--ack-mode", "replicas=1", "--ack-timeout-ms", "10000"]
            if n.role == "replica":
                a += ["--follow", "127.0.0.1:%d" % self.nodes["leader"].repl]
        return a

    def start(self):
        if self.mode == "manual":
            self.nodes["leader"].role = "leader"
            self.nodes["r1"].role = "replica"
        for n in self.nodes.values():
            os.makedirs(n.data, exist_ok=True)
            lf = open(n.log, "a")
            n.proc = subprocess.Popen(self.args(n), stdout=lf, stderr=subprocess.STDOUT,
                                      start_new_session=True)
        if self.mode == "raft":
            self.leader_name = "n1"
        self.wait_all(60)
        if self.mode == "manual":
            self.wait_replicas(30)

    def wait_all(self, timeout):
        deadline = time.time() + timeout
        for n in self.nodes.values():
            while time.time() < deadline:
                if n.proc.poll() is not None:
                    raise RuntimeError("node %s exited rc=%s" % (n.name, n.proc.returncode))
                try:
                    c = n.conn(timeout=2)
                    c.execute("select 1")
                    c.close()
                    break
                except Exception:
                    time.sleep(0.2)
            else:
                raise RuntimeError("node %s did not become ready" % n.name)

    def status(self, n):
        addr = n.raft if self.mode == "raft" else n.repl
        if addr is None:
            return {}
        out = subprocess.run(
            [BIN, "admin", "--addr", "127.0.0.1:%d" % addr, "status",
             "--cluster-secret-file", self.secret],
            capture_output=True, text=True, timeout=15)
        res = {}
        for line in out.stdout.splitlines():
            if "=" in line:
                k, _, v = line.partition("=")
                res[k.strip()] = v.strip()
        return res

    def wait_replicas(self, timeout):
        n = self.nodes["leader"]
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if int(self.status(n).get("replica_count", "0") or 0) >= 1:
                    return
            except Exception:
                pass
            time.sleep(0.3)

    def restart(self, n, timeout=60):
        lf = open(n.log, "a")
        n.proc = subprocess.Popen(self.args(n), stdout=lf, stderr=subprocess.STDOUT,
                                  start_new_session=True)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if n.proc.poll() is not None:
                raise RuntimeError("restarted node %s exited" % n.name)
            try:
                c = n.conn(timeout=2)
                c.execute("select 1")
                c.close()
                return
            except Exception:
                time.sleep(0.2)
        raise RuntimeError("restarted node %s not ready" % n.name)

    def kill(self, n):
        if n.proc and n.proc.poll() is None:
            try:
                os.killpg(os.getpgid(n.proc.pid), signal.SIGKILL)
            except Exception:
                try:
                    n.proc.kill()
                except Exception:
                    pass
            try:
                n.proc.wait(timeout=20)
            except Exception:
                pass

    def stop(self):
        for n in self.nodes.values():
            self.kill(n)


def sql_exec(conn, sql, params=None):
    try:
        with conn.cursor() as c:
            if params:
                c.execute(sql, params)
            else:
                c.execute(sql)
            return {"ok": True, "rowcount": c.rowcount}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "sqlstate": getattr(e, "sqlstate", None),
                "message": str(e).splitlines()[0][:120] if str(e) else repr(e)}


def create_and_preload(leader, t, kind, rows):
    c = leader.conn()
    c.execute("DROP TABLE IF EXISTS %s" % t)
    c.execute("CREATE TABLE %s (ts TIMESTAMP, id LONG, v LONG)" % t)
    with c.cursor() as cur:
        with cur.copy("COPY %s (ts,id,v) FROM STDIN" % t) as cp:
            buf = []
            for i in range(rows):
                buf.append("2020-01-01 00:00:00\t%d\t1\n" % i)
                if len(buf) >= 10000:
                    cp.write("".join(buf))
                    buf = []
            if buf:
                cp.write("".join(buf))
    c.close()


def writer(leader, t, kind, wid, nwrites, stop_event, results):
    import psycopg
    conn = None
    try:
        conn = leader.conn()
        rnd = random.Random(wid * 7919 + int(time.time() * 1000) % 100000)
        ops = ["ins_ok", "ins_bad", "multi", "upsert", "update"]
        local = []
        for k in range(nwrites):
            if stop_event.is_set():
                break
            op = rnd.choice(ops)
            base = wid * 100000 + k
            if kind == "nn":
                bad = "NULL"
            else:
                bad = "-1"
            try:
                with conn.cursor() as c:
                    if op == "ins_ok":
                        c.execute("INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',%d,1)" % (t, base))
                    elif op == "ins_bad":
                        c.execute("INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',%d,%s)" % (t, 900000000 + base, bad))
                    elif op == "multi":
                        c.execute("INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',%d,1),('2020-01-01 00:00:00',%d,1)" % (t, base + 500000, base + 600000))
                    elif op == "upsert":
                        c.execute("INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',%d,1) ON CONFLICT DO NOTHING" % (t, base))
                    else:
                        c.execute("UPDATE %s SET v=2 WHERE id=%d" % (t, base % 100))
                local.append((op, True, None))
            except Exception as e:  # noqa: BLE001
                local.append((op, False, getattr(e, "sqlstate", None)))
        results[wid] = local
    except Exception as e:  # noqa: BLE001
        results[wid] = [("connect", False, repr(e))]
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def scan_node(node, t, kind):
    try:
        c = node.conn()
        if kind == "gen":
            vc = c.execute("SELECT count(*) FROM %s WHERE g IS NULL AND v IS NOT NULL" % t).fetchone()[0]
        elif kind == "nn":
            vc = c.execute("SELECT count(*) FROM %s WHERE v IS NULL" % t).fetchone()[0]
        else:
            vc = c.execute("SELECT count(*) FROM %s WHERE v <= 0" % t).fetchone()[0]
        cnt = c.execute("SELECT count(*) FROM %s" % t).fetchone()[0]
        s = c.execute("SELECT coalesce(sum(id),0), count(DISTINCT id) FROM %s" % t).fetchone()
        ck = c.execute("SELECT count(*) FROM information_schema.table_constraints WHERE table_name='%s'" % t).fetchone()[0]
        c.close()
        return {"ok": True, "violating": int(vc), "count": int(cnt),
                "sum": str(s[0]), "distinct": int(s[1]), "constraints": int(ck)}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": str(e).splitlines()[0][:120]}


def wait_converge(cluster, t, kind, timeout=30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        scans = {name: scan_node(n, t, kind) for name, n in cluster.nodes.items()}
        sigs = set()
        ok = True
        for s in scans.values():
            if not s.get("ok"):
                ok = False
                break
            sigs.add((s["count"], s["sum"], s["distinct"], s["violating"]))
        if ok and len(sigs) == 1:
            return True, scans
        last = scans
        time.sleep(0.3)
    return False, last


def current_leader(cluster):
    if cluster.mode == "raft":
        return cluster.nodes[find_raft_leader(cluster)]
    return cluster.writable()


def run_round(cluster, kind, ri, preload, nwriters, writes_per_writer):
    tag = uuid.uuid4().hex[:6]
    t = "rc_%s_%d_%s" % (kind, ri, tag)
    leader = current_leader(cluster)
    create_and_preload(leader, t, kind, preload)
    results = {}
    stop = threading.Event()
    ths = []
    for w in range(nwriters):
        th = threading.Thread(target=writer, args=(leader, t, kind, w, writes_per_writer, stop, results))
        th.start()
        ths.append(th)
    time.sleep(0.003)
    if kind == "check":
        alter_sql = "ALTER TABLE %s ADD CONSTRAINT ck CHECK (v > 0)" % t
    elif kind == "nn":
        alter_sql = "ALTER TABLE %s ALTER COLUMN v SET NOT NULL" % t
    else:
        alter_sql = "ALTER TABLE %s ADD COLUMN g LONG GENERATED ALWAYS AS (v * 2) STORED" % t
    alter = sql_exec(leader.conn(), alter_sql)
    stop.set()
    for th in ths:
        th.join(timeout=30)
    converged, scans = wait_converge(cluster, t, kind)
    viol = max((s.get("violating", 0) for s in scans.values() if s.get("ok")), default=-1)
    bad = False
    if alter["ok"] and viol > 0:
        bad = True
    if not converged:
        bad = True
    rec = {"round": ri, "kind": kind, "table": t, "alter": alter,
           "violating": viol, "converged": converged, "BAD": bad,
           "scans": scans,
           "writers_ok": sum(1 for v in results.values() for x in v if x[1]),
           "writers_err": sum(1 for v in results.values() for x in v if not x[1])}
    return rec


def run_kills(cluster, nkills, preload=20000):
    """kill -9 the leader at random points during a long ALTER; restart; scan."""
    out = []
    rnd = random.Random(4242)
    for i in range(nkills):
        tag = uuid.uuid4().hex[:6]
        t = "kc_%d_%s" % (i, tag)
        try:
            leader = current_leader(cluster)
            create_and_preload(leader, t, "check", preload)
        except Exception as e:  # noqa: BLE001
            out.append({"kill": i, "error": "preload: " + str(e)[:100]})
            continue
        holder = {}

        def do_alter():
            holder["alter"] = sql_exec(leader.conn(),
                                       "ALTER TABLE %s ADD CONSTRAINT ck CHECK (v > 0)" % t)

        th = threading.Thread(target=do_alter)
        th.start()
        time.sleep(rnd.uniform(0.0, 0.025))
        if cluster.mode == "manual":
            victim = cluster.nodes["r1"]  # keep the leader available for preload/ALTER
        else:
            victim = rnd.choice(list(cluster.nodes.values()))
        cluster.kill(victim)
        th.join(timeout=30)
        try:
            cluster.restart(victim)
        except Exception as e:  # noqa: BLE001
            out.append({"kill": i, "victim": victim.name, "error": "restart: " + str(e)[:100]})
            continue
        converged, scans = wait_converge(cluster, t, "check", timeout=40)
        viol = max((s.get("violating", 0) for s in scans.values() if s.get("ok")), default=-1)
        rec = {"kill": i, "victim": victim.name,
               "alter": holder.get("alter", {"ok": False, "message": "killed mid-flight"}),
               "converged": converged, "violating": viol,
               "BAD": (not converged) or viol > 0, "scans": scans}
        out.append(rec)
    return out


def run_window_round(cluster, kind, delay_ms, preload):
    """Round-1 style precise attack: clean table, start ALTER, then inject one
    deliberately violating row at a controlled delay during validation.
    H1 is present iff the ALTER reports success while that row survives."""
    tag = uuid.uuid4().hex[:6]
    t = "wr_%d_%s" % (delay_ms, tag)
    leader = current_leader(cluster)
    create_and_preload(leader, t, kind, preload)
    if kind == "check":
        alter_sql = "ALTER TABLE %s ADD CONSTRAINT ck CHECK (v > 0)" % t
        bad_sql = "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',999999999,-1)" % t
    elif kind == "nn":
        alter_sql = "ALTER TABLE %s ALTER COLUMN v SET NOT NULL" % t
        bad_sql = "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',999999999,NULL)" % t
    else:
        alter_sql = "ALTER TABLE %s ADD COLUMN g LONG GENERATED ALWAYS AS (v * 2) STORED" % t
        bad_sql = "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',999999999,-1)" % t
    holder = {}

    def do_alter():
        holder["alter"] = sql_exec(leader.conn(), alter_sql)

    th = threading.Thread(target=do_alter)
    th.start()
    time.sleep(delay_ms / 1000.0)
    injected = sql_exec(leader.conn(), bad_sql)
    th.join(timeout=60)
    converged, scans = wait_converge(cluster, t, kind, timeout=30)
    viol = max((s.get("violating", 0) for s in scans.values() if s.get("ok")), default=-1)
    alter = holder.get("alter", {"ok": False})
    bad = bool(alter["ok"] and viol > 0) or not converged
    return {"kind": kind, "delay_ms": delay_ms, "table": t,
            "alter": alter, "injected": injected, "violating": viol,
            "converged": converged, "BAD": bad, "scans": scans}


def run_windows(cluster, reps, preload):
    delays = [0, 1, 2, 5, 10, 20, 40, 80]
    out = []
    for kind in ("check", "nn", "gen"):
        for d in delays:
            for r in range(reps):
                rec = run_window_round(cluster, kind, d, preload)
                out.append(rec)
                if rec["BAD"]:
                    print("WINDOW BAD", kind, d, r, rec["alter"], rec["violating"], flush=True)
    return out


def find_raft_leader(cluster):
    for name, n in cluster.nodes.items():
        try:
            c = n.conn()
            # a write to a fresh table succeeds only on the leader
            t = "leadprobe_" + uuid.uuid4().hex[:6]
            r = sql_exec(c, "CREATE TABLE %s (ts TIMESTAMP, id LONG)" % t)
            c.close()
            if r["ok"]:
                return name
        except Exception:
            pass
    return "n1"


def raft_leader_change(cluster, preload=20000):
    t = "lc_" + uuid.uuid4().hex[:6]
    old = current_leader(cluster)
    create_and_preload(old, t, "check", preload)
    holder = {}

    def do_alter():
        holder["alter"] = sql_exec(old.conn(),
                                   "ALTER TABLE %s ADD CONSTRAINT ck CHECK (v > 0)" % t)

    th = threading.Thread(target=do_alter)
    th.start()
    time.sleep(0.004)
    cluster.kill(old)
    th.join(timeout=30)
    # wait for a new leader to be elected and writable
    deadline = time.time() + 40
    newlead = None
    while time.time() < deadline:
        for name, n in cluster.nodes.items():
            if n is old or n.proc is None or n.proc.poll() is not None:
                continue
            try:
                c = n.conn(timeout=2)
                r = sql_exec(c, "CREATE TABLE lcprobe_%s (ts TIMESTAMP)" % uuid.uuid4().hex[:6])
                c.close()
                if r["ok"]:
                    newlead = n
                    break
            except Exception:
                pass
        if newlead:
            break
        time.sleep(0.5)
    if not newlead:
        return {"BAD": True, "error": "no new leader elected"}
    cluster.restart(old)
    converged, scans = wait_converge(cluster, t, "check", timeout=40)
    viol = max((s.get("violating", 0) for s in scans.values() if s.get("ok")), default=-1)
    return {"old_leader": old.name, "new_leader": newlead.name,
            "alter": holder.get("alter"), "converged": converged,
            "violating": viol, "BAD": (not converged) or viol > 0, "scans": scans}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["standalone", "manual", "raft"], required=True)
    ap.add_argument("--rounds", type=int, default=300)
    ap.add_argument("--kills", type=int, default=0)
    ap.add_argument("--preload", type=int, default=2000)
    ap.add_argument("--writers", type=int, default=24)
    ap.add_argument("--writes", type=int, default=40)
    ap.add_argument("--leader-change", type=int, default=0)
    ap.add_argument("--windows", type=int, default=0,
                    help="reps per delay for the precise validation-window attack")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    worktag = uuid.uuid4().hex[:8]
    cluster = Cluster(args.mode, worktag)
    out = {"mode": args.mode, "rounds": [], "kills": [], "leader_change": None,
           "windows": []}
    def checkpoint():
        if args.out:
            s = {"mode": args.mode, "rounds": len(out["rounds"]),
                 "bad_rounds": sum(1 for r in out["rounds"] if r.get("BAD")),
                 "kills": len(out["kills"]),
                 "bad_kills": sum(1 for k in out["kills"] if k.get("BAD")),
                 "windows": len(out["windows"]),
                 "bad_windows": sum(1 for w in out["windows"] if w.get("BAD")),
                 "leader_change": out["leader_change"]}
            with open(args.out, "w") as f:
                f.write(json.dumps({"summary": s, "detail": out}, indent=1, default=str))

    try:
        cluster.start()
        kinds = ["check", "nn", "gen"]
        for ri in range(args.rounds):
            rec = run_round(cluster, kinds[ri % 3], ri, args.preload,
                            args.writers, args.writes)
            out["rounds"].append(rec)
            if (ri + 1) % 10 == 0 or rec["BAD"]:
                print("round %d kind=%s BAD=%s viol=%s conv=%s alter=%s" % (
                    ri, rec["kind"], rec["BAD"], rec["violating"],
                    rec["converged"], rec["alter"].get("ok")), flush=True)
            if (ri + 1) % 25 == 0:
                checkpoint()
        checkpoint()
        if args.kills:
            try:
                out["kills"] = run_kills(cluster, args.kills)
            except Exception as e:  # noqa: BLE001
                out["kills_error"] = repr(e)
            print("kills done BAD=%d" % sum(1 for k in out["kills"] if k.get("BAD")), flush=True)
            checkpoint()
        if args.leader_change and args.mode == "raft":
            try:
                out["leader_change"] = raft_leader_change(cluster)
            except Exception as e:  # noqa: BLE001
                out["leader_change"] = {"BAD": True, "error": repr(e)}
            print("leader_change", out["leader_change"].get("BAD"), flush=True)
            checkpoint()
        if args.windows:
            try:
                out["windows"] = run_windows(cluster, args.windows, args.preload)
            except Exception as e:  # noqa: BLE001
                out["windows_error"] = repr(e)
            print("windows done BAD=%d total=%d" % (
                sum(1 for w in out["windows"] if w.get("BAD")), len(out["windows"])), flush=True)
            checkpoint()
    finally:
        try:
            cluster.stop()
        except Exception:
            pass
        checkpoint()

    summary = {
        "mode": args.mode,
        "rounds": len(out["rounds"]),
        "bad_rounds": sum(1 for r in out["rounds"] if r.get("BAD")),
        "violating_rounds": sum(1 for r in out["rounds"] if r.get("violating", 0) > 0),
        "nonconverged_rounds": sum(1 for r in out["rounds"] if not r.get("converged")),
        "kills": len(out["kills"]),
        "bad_kills": sum(1 for k in out["kills"] if k.get("BAD")),
        "leader_change": out["leader_change"],
        "windows": len(out["windows"]),
        "bad_windows": sum(1 for w in out["windows"] if w.get("BAD")),
    }
    text = json.dumps({"summary": summary, "detail": out}, indent=1, default=str)
    if args.out:
        with open(args.out, "w") as f:
            f.write(text)
        print("SUMMARY", json.dumps(summary), flush=True)
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
