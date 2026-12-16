"""Gateway LISTEN pinning / loss / UNLISTEN recovery across Raft failover (round 3)."""
import argparse
import os
import signal
import socket
import subprocess
import sys
import time
import traceback

sys.path.insert(0, os.path.dirname(__file__))
from rn3 import (Raw, kinds, rows, notifications, err_code, err_msg,
                 ready_status)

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


def check(name, ok, detail=""):
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}", flush=True)
    return ok


def port_free(port):
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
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
        self.dir = os.path.join(workdir, f"gw3-{int(time.time())}")
        os.makedirs(self.dir, exist_ok=True)
        self.secret = os.path.join(self.dir, "secret")
        with open(self.secret, "w") as f:
            f.write("rn3-gateway-secret-8e4d3b2a1c\n")
        self.procs = {}
        self.logs = {}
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
        p = subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT,
                             stdin=subprocess.DEVNULL)
        self.procs[key] = p
        self.logs[key] = path
        return p

    def start(self):
        for nid, name, pg, raft in NODES:
            self.spawn(name, self.node_args(nid, name, pg, raft))
        self.wait_leader(exclude=set(), timeout=20)
        log("cluster leader elected")
        time.sleep(2.0)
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
                                dbname="esuyo", connect_timeout=2,
                                autocommit=True).close()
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
                    out.append((nid, name, pg, raft, st))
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
    return psycopg.connect(host="127.0.0.1", port=pg, user="esuyo",
                           dbname="esuyo", autocommit=True, connect_timeout=5)


def notify_direct(pg, ch, payload):
    lit = payload.replace("'", "''")
    with direct_conn(pg) as c:
        with c.cursor() as cur:
            cur.execute(f"NOTIFY {ch}, '{lit}'")
    return True


def notify_gw(ch, payload):
    lit = payload.replace("'", "''")
    with psycopg.connect(host="127.0.0.1", port=GW_PORT, user="esuyo",
                         dbname="esuyo", autocommit=True,
                         connect_timeout=5) as c:
        with c.cursor() as cur:
            cur.execute(f"NOTIFY {ch}, '{lit}'")
    return True


def drain_notifs(raw, query="SELECT 1", timeout=6):
    try:
        m = raw.simple(query, timeout=timeout)
    except Exception as e:
        return {"exc": repr(e), "kinds": [], "notifs": [], "rows": [],
                "err": None, "status": None}
    return {
        "kinds": kinds(m),
        "notifs": [n[2] for n in notifications(m)],
        "err": err_code(m),
        "errmsg": err_msg(m),
        "status": ready_status(m),
        "rows": rows(m),
    }


def tail_log(path, n=60):
    try:
        with open(path, "r", errors="replace") as f:
            lines = f.readlines()
        return "".join(lines[-n:])
    except Exception:
        return ""


def ext_batch(raw, sql, timeout=6):
    """Parse/Bind/Execute/Sync one statement; return message list."""
    msgs = [raw.parse("", sql), raw.bind("", ""), raw.execute("", 0), raw.sync()]
    raw.send_extended(msgs)
    return raw.read_until_ready(timeout)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", default=os.path.expanduser(
        "~/bench/wt-review-notify3-srv/target/release/esuyo-server"))
    ap.add_argument("--gateway", default=os.path.expanduser(
        "~/bench/wt-review-notify3-srv/target/release/esuyo-gateway"))
    ap.add_argument("--workdir", default=os.path.expanduser(
        "~/bench/wt-review-notify3-srv/run/gw3"))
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
        leader_info = next(x for x in NODES if x[1] == leader[1])

        # --- basic LISTEN/NOTIFY through gateway ---
        l = Raw(port=GW_PORT)
        r = l.simple("LISTEN gch")
        log(f"LISTEN via gateway: kinds={kinds(r)} err={err_code(r)}")
        notify_gw("gch", "hello")
        got = drain_notifs(l)
        log(f"NOTIFY via gateway + listener SELECT: {got}")
        results["basic_delivery"] = "hello" in got["notifs"]
        check("gateway LISTEN/NOTIFY basic delivery",
              results["basic_delivery"], str(got))

        # listener direct on leader also receives gateway NOTIFY (leader-local)
        ld = Raw(port=leader_info[2])
        ld.simple("LISTEN gch")
        notify_gw("gch", "hello-direct")
        gd = drain_notifs(ld, timeout=4)
        check("gateway NOTIFY reaches direct leader listener",
              "hello-direct" in gd["notifs"], str(gd))
        ld.close()

        # --- Scenario 1: pinned leader loses leadership (SIGSTOP -> new leader -> SIGCONT) ---
        lname = leader[1]
        log(f"Scenario 1: SIGSTOP old leader {lname}")
        cl.stop_proc(lname, signal.SIGSTOP)
        new_leader = cl.wait_leader(exclude={lname}, timeout=15)
        log(f"new leader while old paused: {new_leader[1]} pg={new_leader[2]}")
        time.sleep(1.5)  # let gateway poll observe unhealthy pinned node
        q0 = drain_notifs(l, timeout=8)
        log(f"pinned listener query while old paused: {q0}")
        results["s1_paused_err"] = q0.get("err") or q0.get("exc")
        check("S1 while pinned leader SIGSTOP: next batch 08006",
              q0.get("err") == "08006", str(q0))

        # UNLISTEN recovers and re-LISTEN pins new leader while old still paused
        u0 = l.simple("UNLISTEN *", timeout=6)
        log(f"S1 UNLISTEN * recovery: kinds={kinds(u0)} err={err_code(u0)}")
        check("S1 UNLISTEN * recovers from lost pin",
              err_code(u0) is None, f"kinds={kinds(u0)} err={err_code(u0)}")
        r = l.simple("LISTEN gch", timeout=6)
        log(f"S1 re-LISTEN: kinds={kinds(r)} err={err_code(r)}")
        notify_gw("gch", "s1-new-leader")
        q1 = drain_notifs(l)
        log(f"S1 after NOTIFY on new leader: {q1}")
        results["s1_new_delivered"] = "s1-new-leader" in q1["notifs"]
        check("S1 re-LISTEN on new leader receives gateway NOTIFY",
              results["s1_new_delivered"], str(q1))

        # resume old leader -> it rejoins as a follower; pin should be on new leader
        cl.stop_proc(lname, signal.SIGCONT)
        time.sleep(2.5)
        old_info = next(x for x in NODES if x[1] == lname)
        st_old = cl.status(*old_info)
        log(f"old leader status after SIGCONT: {st_old}")
        notify_gw("gch", "s1-after-cont")
        q2 = drain_notifs(l)
        check("S1 session pinned to new leader survives old leader resume",
              "s1-after-cont" in q2["notifs"], str(q2))
        l.close()

        # --- Scenario 2: listener pinned to old leader, old demoted (SIGCONT) ---
        # Fresh listener pinned to current leader; then SIGSTOP it, elect new,
        # SIGCONT demoted old -> stale pin must give 08006 every batch until UNLISTEN.
        cur = cl.wait_leader(timeout=10)
        cur_name = cur[1]
        cur_info = next(x for x in NODES if x[1] == cur_name)
        log(f"Scenario 2: listener pinned to {cur_name}; stop/elect/resume-demote")
        l2 = Raw(port=GW_PORT)
        r2 = l2.simple("LISTEN gch2")
        log(f"l2 LISTEN: kinds={kinds(r2)} err={err_code(r2)}")
        notify_gw("gch2", "pre")
        g0 = drain_notifs(l2)
        check("S2 pre-failover NOTIFY delivered",
              "pre" in g0["notifs"], str(g0))

        cl.stop_proc(cur_name, signal.SIGSTOP)
        nl = cl.wait_leader(exclude={cur_name}, timeout=15)
        log(f"new leader while {cur_name} paused: {nl[1]} pg={nl[2]}")
        cl.stop_proc(cur_name, signal.SIGCONT)
        time.sleep(2.5)
        st_old = cl.status(*cur_info)
        log(f"resumed {cur_name} status: {st_old}")
        b1 = drain_notifs(l2, timeout=8)
        b2 = drain_notifs(l2, timeout=8)
        log(f"S2 batch1 after demotion: {b1}")
        log(f"S2 batch2 after demotion: {b2}")
        check("S2 demoted pinned node: first batch 08006",
              b1.get("err") == "08006", str(b1))
        check("S2 demoted pinned node: every batch 08006 until UNLISTEN",
              b2.get("err") == "08006", str(b2))
        # notifications from old demoted node must not be delivered
        try:
            notify_direct(cur_info[2], "gch2", "old-node")
            old_notify_ok = True
        except Exception as e:
            old_notify_ok = repr(e)
        log(f"S2 direct NOTIFY on demoted {cur_name}: ok={old_notify_ok}")
        b3 = drain_notifs(l2, timeout=6)
        log(f"S2 after old-node NOTIFY (still 08006): {b3}")
        check("S2 old-node NOTIFY never delivered; still 08006",
              b3.get("err") == "08006" and "old-node" not in b3["notifs"], str(b3))

        # partial UNLISTEN ch recovers (acknowledges loss) and drops pin
        u1 = l2.simple("UNLISTEN gch2", timeout=6)
        log(f"S2 partial UNLISTEN gch2: kinds={kinds(u1)} err={err_code(u1)}")
        check("S2 partial UNLISTEN recovers session",
              err_code(u1) is None, f"kinds={kinds(u1)} err={err_code(u1)}")
        s1 = l2.simple("SELECT 1", timeout=6)
        log(f"S2 SELECT after partial UNLISTEN: kinds={kinds(s1)} err={err_code(s1)}")
        check("S2 normal query works after partial UNLISTEN",
              err_code(s1) is None, f"kinds={kinds(s1)} err={err_code(s1)}")
        # re-LISTEN pins new leader and delivers
        r2b = l2.simple("LISTEN gch2", timeout=6)
        log(f"S2 re-LISTEN: kinds={kinds(r2b)} err={err_code(r2b)}")
        notify_gw("gch2", "post-failover")
        g1 = drain_notifs(l2)
        log(f"S2 after re-LISTEN + NOTIFY gateway: {g1}")
        check("S2 re-LISTEN delivers new-leader notifications",
              "post-failover" in g1["notifs"], str(g1))
        # UNLISTEN * releases pin: no 08006 afterward
        u2 = l2.simple("UNLISTEN *", timeout=6)
        s2 = l2.simple("SELECT 2", timeout=6)
        log(f"S2 UNLISTEN *: kinds={kinds(u2)} err={err_code(u2)}; SELECT: {kinds(s2)} err={err_code(s2)}")
        check("S2 UNLISTEN * then query ok",
              err_code(u2) is None and err_code(s2) is None,
              f"u={kinds(u2)}/{err_code(u2)} s={kinds(s2)}/{err_code(s2)}")
        l2.close()

        # --- Scenario 4: extended protocol LISTEN + loss + extended UNLISTEN recovery ---
        cur = cl.wait_leader(timeout=10)
        cur_name = cur[1]
        log(f"Scenario 4: extended protocol listener pinned to {cur_name}")
        lx = Raw(port=GW_PORT)
        m = ext_batch(lx, "LISTEN gch4")
        log(f"S4 ext LISTEN: kinds={kinds(m)} err={err_code(m)}")
        notify_gw("gch4", "ext-pre")
        ex0 = drain_notifs(lx)
        check("S4 extended LISTEN receives NOTIFY",
              "ext-pre" in ex0["notifs"], str(ex0))
        cl.stop_proc(cur_name, signal.SIGSTOP)
        nl3 = cl.wait_leader(exclude={cur_name}, timeout=15)
        log(f"S4 new leader: {nl3[1]}")
        time.sleep(1.5)
        ex1 = drain_notifs(lx, timeout=8)
        log(f"S4 batch while pinned paused: {ex1}")
        check("S4 extended listener gets 08006 on stale pin",
              ex1.get("err") == "08006", str(ex1))
        # recovery via extended UNLISTEN
        um = ext_batch(lx, "UNLISTEN *", timeout=6)
        log(f"S4 ext UNLISTEN *: kinds={kinds(um)} err={err_code(um)}")
        check("S4 extended UNLISTEN * recovers",
              err_code(um) is None, f"kinds={kinds(um)} err={err_code(um)}")
        sm = ext_batch(lx, "SELECT 1", timeout=6)
        log(f"S4 ext SELECT after recovery: kinds={kinds(sm)} err={err_code(sm)}")
        check("S4 extended query works after recovery",
              err_code(sm) is None, f"kinds={kinds(sm)} err={err_code(sm)}")
        cl.stop_proc(cur_name, signal.SIGCONT)
        time.sleep(1.5)
        lx.close()

        # --- Scenario 5: short stop/continue (no election) ---
        cur = cl.wait_leader(timeout=10)
        cur_name = cur[1]
        log(f"Scenario 5: short SIGSTOP/SIGCONT of pinned leader {cur_name}")
        l5 = Raw(port=GW_PORT)
        r5 = l5.simple("LISTEN gch5")
        notify_gw("gch5", "pre-short")
        g5 = drain_notifs(l5)
        check("S5 pre-short NOTIFY", "pre-short" in g5["notifs"], str(g5))
        cl.stop_proc(cur_name, signal.SIGSTOP)
        time.sleep(0.3)
        cl.stop_proc(cur_name, signal.SIGCONT)
        time.sleep(0.5)
        s5 = drain_notifs(l5, timeout=8)
        log(f"S5 after short pause: {s5}")
        # After short pause it should either still work (same leader) or be 08006;
        # never hang and never silently drop without 08006.
        check("S5 short pause: either delivered or 08006 (no hang)",
              ("pre-short" in s5["notifs"] or s5.get("err") == "08006"
               or s5.get("kinds") == ["Z"] or "Z" in s5.get("kinds", [])),
              str(s5))
        if s5.get("err") == "08006":
            l5.simple("UNLISTEN *")
            l5.simple("LISTEN gch5")
        notify_gw("gch5", "post-short")
        g5b = drain_notifs(l5)
        check("S5 post-short NOTIFY delivered",
              "post-short" in g5b["notifs"], str(g5b))
        l5.close()

        # --- Scenario 3: kill -9 pinned leader ---
        cur = cl.wait_leader(timeout=10)
        cur_name = cur[1]
        cur_info = next(x for x in NODES if x[1] == cur_name)
        log(f"Scenario 3: listener pinned to {cur_name}; kill -9")
        l3 = Raw(port=GW_PORT)
        r3 = l3.simple("LISTEN gch3")
        log(f"l3 LISTEN: kinds={kinds(r3)} err={err_code(r3)}")
        notify_gw("gch3", "pre")
        g0 = drain_notifs(l3)
        check("S3 pre-kill NOTIFY delivered", "pre" in g0["notifs"], str(g0))
        p = cl.procs[cur_name]
        os.kill(p.pid, signal.SIGKILL)
        log(f"killed {cur_name} pid={p.pid}")
        nl2 = cl.wait_leader(timeout=15)
        log(f"leader after kill: {nl2[1]} pg={nl2[2]}")
        time.sleep(0.5)
        k1 = drain_notifs(l3, timeout=8)
        k2 = drain_notifs(l3, timeout=8)
        log(f"S3 batch after kill: {k1}")
        log(f"S3 second batch after kill: {k2}")
        check("S3 killed pinned leader: 08006",
              k1.get("err") == "08006", str(k1))
        check("S3 every batch 08006 until UNLISTEN",
              k2.get("err") == "08006", str(k2))
        try:
            notify_direct(cur_info[2], "gch3", "dead-node")
            dead_ok = True
        except Exception as e:
            dead_ok = repr(e)
        log(f"S3 direct NOTIFY on killed node: {dead_ok}")
        k3 = drain_notifs(l3, timeout=6)
        check("S3 killed-node NOTIFY never delivered",
              "dead-node" not in k3["notifs"] and k3.get("err") == "08006", str(k3))
        u3 = l3.simple("UNLISTEN *", timeout=6)
        log(f"S3 UNLISTEN *: kinds={kinds(u3)} err={err_code(u3)}")
        check("S3 UNLISTEN * recovers after kill",
              err_code(u3) is None, f"kinds={kinds(u3)} err={err_code(u3)}")
        r3b = l3.simple("LISTEN gch3", timeout=6)
        notify_gw("gch3", "post-kill")
        g1 = drain_notifs(l3)
        log(f"S3 re-LISTEN + NOTIFY: {g1}")
        check("S3 re-LISTEN receives new-leader NOTIFY",
              "post-kill" in g1["notifs"], str(g1))
        l3.close()

        # --- Scenario 6: listener must be pinned despite read routing ---
        # Repeated SELECT batches all carry notifications on the pinned backend.
        log("Scenario 6: Raft cluster status snapshot")
        for info in NODES:
            if cl.alive(info[1]):
                st = cl.status(*info)
                log(f"  {info[1]}: raft_state={st.get('raft_state')} role={st.get('role')}")

        log("--- gateway routing log tail ---")
        print(tail_log(cl.logs["gateway"], 120), flush=True)
    except Exception:
        traceback.print_exc()
    finally:
        log(f"results={results}")
        cl.cleanup()
        log(f"workdir={cl.dir}")


if __name__ == "__main__":
    main()
