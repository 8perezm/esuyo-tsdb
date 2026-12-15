"""Gateway LISTEN pinning across Raft leader failover (live 3-node cluster).

Run on the server with the release binaries built from the worktree:
  PYTHONPATH=$HOME/bench/pyclient python3 probes_gateway.py \
      --server ~/bench/wt-review-notify2-srv/target/release/esuyo-server \
      --gateway ~/bench/wt-review-notify2-srv/target/release/esuyo-gateway \
      --workdir ~/bench/wt-review-notify2-srv/run/gw
"""
import argparse
import os
import signal
import socket
import subprocess
import sys
import time
import traceback

sys.path.insert(0, os.path.dirname(__file__))
from rn2 import Raw, kinds, rows, notifications, err_code, err_msg, ready_status

import psycopg

PORTS = [19821, 19822, 19823, 19824, 19825, 19826]
GW_PORT = 19827
NODES = [
    (1, "node1", PORTS[0], PORTS[1]),
    (2, "node2", PORTS[2], PORTS[3]),
    (3, "node3", PORTS[4], PORTS[5]),
]


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def port_free(port):
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        s.close()


class Cluster:
    def __init__(self, server, gateway, workdir):
        self.server = server
        self.gateway = gateway
        self.dir = os.path.join(workdir, f"gw-{int(time.time())}")
        os.makedirs(self.dir, exist_ok=True)
        self.secret = os.path.join(self.dir, "secret")
        with open(self.secret, "w") as f:
            f.write("rn2-gateway-secret-7f3c2a1e9b\n")
        self.procs = {}     # id -> Popen
        self.logs = {}      # id -> path
        self.stopped = set()

    def node_args(self, nid, name, pg, raft):
        args = [
            self.server, "--data-dir", os.path.join(self.dir, f"d-{name}"),
            "--listen", f"127.0.0.1:{pg}", "--auth", "trust",
            "--cluster-secret-file", self.secret, "--wal-sync", "batch",
            "--raft-read-mode", "readindex", "--raft-id", name[4:],
            "--raft-listen", f"127.0.0.1:{raft}",
            "--raft-election-timeout-ms", "800-1600",
            "--raft-heartbeat-ms", "150",
        ]
        for i2, _n2, pg2, raft2 in NODES:
            args += ["--raft-peer", f"{i2}=127.0.0.1:{pg2}@127.0.0.1:{raft2}"]
        return args

    def spawn(self, key, args):
        path = os.path.join(self.dir, f"{key}.log")
        f = open(path, "ab")
        p = subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
        self.procs[key] = p
        self.logs[key] = path
        return p

    def start(self):
        for nid, name, pg, raft in NODES:
            self.spawn(name, self.node_args(nid, name, pg, raft))
        # wait for a leader
        self.wait_leader(exclude=set(), timeout=20)
        log("cluster leader elected")
        time.sleep(2.0)  # let quorum/status settle before driving traffic
        gw_args = [
            self.gateway, "--listen", f"127.0.0.1:{GW_PORT}",
            "--auth", "trust", "--backend-auth", "trust", "--backend-user", "esuyo",
            "--cluster-secret-file", self.secret,
            "--poll-interval-ms", "200", "--log-routing",
        ]
        for nid, name, pg, raft in NODES:
            gw_args += ["--node", f"127.0.0.1:{pg}@127.0.0.1:{raft}"]
        self.spawn("gateway", gw_args)
        deadline = time.time() + 15
        while time.time() < deadline:
            p = self.procs["gateway"]
            if p.poll() is not None:
                raise RuntimeError(f"gateway exited {p.returncode}")
            try:
                psycopg.connect(host="127.0.0.1", port=GW_PORT, user="esuyo",
                                dbname="esuyo", connect_timeout=2, autocommit=True).close()
                log("gateway listening")
                return
            except Exception:
                time.sleep(0.2)
        raise RuntimeError("gateway did not listen")

    def status(self, nid, name, pg, raft):
        try:
            out = subprocess.run(
                [self.server, "admin", "--addr", f"127.0.0.1:{raft}", "status",
                 "--cluster-secret-file", self.secret],
                capture_output=True, text=True, timeout=5)
        except Exception:
            return {}
        res = {}
        for line in out.stdout.splitlines():
            if "=" in line:
                k, _, v = line.partition("=")
                res[k.strip()] = v.strip()
        return res

    def alive(self, name):
        p = self.procs.get(name)
        return p is not None and p.poll() is None

    def leaders(self):
        out = []
        for nid, name, pg, raft in NODES:
            if self.alive(name):
                st = self.status(nid, name, pg, raft)
                if st.get("raft_state") == "leader":
                    out.append((nid, name, pg, raft))
        return out

    def wait_leader(self, exclude=set(), timeout=15):
        end = time.time() + timeout
        while time.time() < end:
            ls = [x for x in self.leaders() if x[1] not in exclude]
            if len(ls) == 1:
                return ls[0]
            time.sleep(0.2)
        raise RuntimeError(f"no unique leader within {timeout}s; leaders={self.leaders()}")

    def stop_proc(self, name, sig=signal.SIGSTOP):
        p = self.procs.get(name)
        if p and p.poll() is None:
            os.kill(p.pid, sig)
            if sig == signal.SIGSTOP:
                self.stopped.add(name)
            elif sig == signal.SIGCONT:
                self.stopped.discard(name)

    def cleanup(self):
        for name in list(self.stopped):
            try:
                self.stop_proc(name, signal.SIGCONT)
            except Exception:
                pass
        for key, p in self.procs.items():
            if p.poll() is None:
                try:
                    p.terminate()
                except Exception:
                    pass
        deadline = time.time() + 5
        for key, p in self.procs.items():
            while p.poll() is None and time.time() < deadline:
                time.sleep(0.05)
            if p.poll() is None:
                try:
                    p.kill()
                except Exception:
                    pass
        self.procs.clear()
        log(f"cleanup done; logs in {self.dir}")


def direct_conn(pg):
    return psycopg.connect(host="127.0.0.1", port=pg, user="esuyo", dbname="esuyo",
                           autocommit=True, connect_timeout=5)


def gw_conn():
    return psycopg.connect(host="127.0.0.1", port=GW_PORT, user="esuyo", dbname="esuyo",
                           autocommit=True, connect_timeout=5)


def notify_direct(pg, ch, payload):
    lit = payload.replace("'", "''")
    with direct_conn(pg) as c:
        with c.cursor() as cur:
            cur.execute(f"NOTIFY {ch}, '{lit}'")
    return True


def notify_gw(ch, payload):
    lit = payload.replace("'", "''")
    with gw_conn() as c:
        with c.cursor() as cur:
            cur.execute(f"NOTIFY {ch}, '{lit}'")
    return True


def drain_notifs(raw, query="SELECT 1", timeout=6):
    try:
        m = raw.simple(query, timeout=timeout)
    except Exception as e:
        return {"exc": repr(e), "kinds": [], "notifs": [], "rows": []}
    return {
        "kinds": kinds(m),
        "notifs": [n[2] for n in notifications(m)],
        "err": err_code(m),
        "errmsg": err_msg(m),
        "rows": rows(m),
    }


def tail_log(path, n=40):
    try:
        with open(path, "r", errors="replace") as f:
            lines = f.readlines()
        return "".join(lines[-n:])
    except Exception:
        return ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", default=os.path.expanduser(
        "~/bench/wt-review-notify2-srv/target/release/esuyo-server"))
    ap.add_argument("--gateway", default=os.path.expanduser(
        "~/bench/wt-review-notify2-srv/target/release/esuyo-gateway"))
    ap.add_argument("--workdir", default=os.path.expanduser(
        "~/bench/wt-review-notify2-srv/run/gw"))
    args = ap.parse_args()
    for p in PORTS + [GW_PORT]:
        if not port_free(p):
            raise SystemExit(f"port {p} already in use")
    cl = Cluster(args.server, args.gateway, args.workdir)
    results = {}
    try:
        cl.start()
        leader = cl.wait_leader(timeout=20)
        log(f"leader = {leader[1]} pg={leader[2]}")

        # --- basic LISTEN/NOTIFY through gateway ---
        l = Raw(port=GW_PORT)
        r = l.simple("LISTEN gch")
        log(f"LISTEN via gateway: kinds={kinds(r)} err={err_code(r)}")
        notify_gw("gch", "hello")
        got = drain_notifs(l)
        log(f"NOTIFY via gateway + listener SELECT: {got}")
        results["basic_delivery"] = "hello" in got["notifs"]
        print(f"[{'PASS' if results['basic_delivery'] else 'FAIL'}] gateway LISTEN/NOTIFY basic delivery: {got}", flush=True)

        # --- Scenario 1: leader loses leadership but stays alive (SIGSTOP -> election -> SIGCONT) ---
        lname = leader[1]
        log(f"Scenario 1: SIGSTOP old leader {lname}")
        cl.stop_proc(lname, signal.SIGSTOP)
        try:
            new_leader = cl.wait_leader(exclude={lname}, timeout=15)
        except Exception as e:
            log(f"FAILED to elect new leader: {e}")
            raise
        log(f"new leader while old paused: {new_leader[1]} pg={new_leader[2]}")
        # resume old leader -> it should rejoin as a follower
        cl.stop_proc(lname, signal.SIGCONT)
        time.sleep(2.5)
        old_info = next(x for x in NODES if x[1] == lname)
        st_old = cl.status(*old_info)
        log(f"old leader status after SIGCONT: {st_old}")
        # listener query while pinned to old node
        q1 = drain_notifs(l)
        log(f"pinned listener query after alive failover: {q1}")
        # notify on new leader then on old (demoted) node
        log(f"NOTIFY gch 'from-new-leader' on {new_leader[1]} (pg {new_leader[2]})")
        notify_direct(new_leader[2], "gch", "from-new-leader")
        q2 = drain_notifs(l)
        log(f"listener after NOTIFY on NEW leader: {q2}")
        log(f"NOTIFY gch 'from-old-node' on old leader node {lname} (pg {old_info[2]})")
        try:
            notify_direct(old_info[2], "gch", "from-old-node")
            old_notify_ok = True
        except Exception as e:
            old_notify_ok = repr(e)
        log(f"old-node direct NOTIFY ok={old_notify_ok}")
        q3 = drain_notifs(l)
        log(f"listener after NOTIFY on OLD node: {q3}")

        results["s1_query_error"] = q1.get("err") or q1.get("exc")
        results["s1_new_leader_delivered"] = "from-new-leader" in q2["notifs"]
        results["s1_old_node_delivered"] = "from-old-node" in q3["notifs"]
        print(f"[{'PASS' if not results['s1_new_leader_delivered'] else 'FAIL'}] scenario1 new-leader NOTIFY NOT delivered / observed={q2} (pinned to old node?)", flush=True)
        print(f"[{'PASS' if results['s1_old_node_delivered'] else 'INFO'}] scenario1 old-node NOTIFY delivered={results['s1_old_node_delivered']} q3={q3}", flush=True)

        log("--- gateway routing log (scenario 1) ---")
        print(tail_log(cl.logs["gateway"], 120), flush=True)

        # --- Scenario 2: pinned node dies (kill current leader) ---
        cur = cl.wait_leader(timeout=10)
        log(f"Scenario 2: new listener + kill current leader {cur[1]}")
        l2 = Raw(port=GW_PORT)
        r2 = l2.simple("LISTEN gch2")
        log(f"l2 LISTEN: kinds={kinds(r2)} err={err_code(r2)}")
        notify_gw("gch2", "pre")
        g0 = drain_notifs(l2)
        log(f"l2 initial: {g0}")
        p = cl.procs[cur[1]]
        os.kill(p.pid, signal.SIGKILL)
        log(f"killed {cur[1]} pid={p.pid}")
        try:
            nl = cl.wait_leader(timeout=15)
        except Exception as e:
            log(f"FAILED to elect after kill: {e}")
            raise
        log(f"leader after kill: {nl[1]} pg={nl[2]}")
        time.sleep(0.5)
        k1 = drain_notifs(l2, timeout=8)
        log(f"l2 query after pinned node killed: {k1}")
        k2 = drain_notifs(l2, timeout=8)
        log(f"l2 second query after kill: {k2}")
        try:
            notify_direct(nl[2], "gch2", "post-kill")
            log("NOTIFY gch2 'post-kill' on new leader ok")
        except Exception as e:
            log(f"direct notify new leader failed: {e!r}")
        k3 = drain_notifs(l2, timeout=8)
        log(f"l2 after NOTIFY on new leader: {k3}")
        results["s2_postkill_delivered"] = "post-kill" in k3.get("notifs", [])
        print(f"[{'INFO' if not results['s2_postkill_delivered'] else 'PASS'}] scenario2 after pinned-node kill: k1={k1} k2={k2} k3={k3}", flush=True)

        log("--- gateway routing log tail (scenario 2) ---")
        print(tail_log(cl.logs["gateway"], 60), flush=True)
        l.close()
        l2.close()
    except Exception:
        traceback.print_exc()
    finally:
        log(f"results={results}")
        cl.cleanup()
        log(f"workdir={cl.dir}")


if __name__ == "__main__":
    main()
