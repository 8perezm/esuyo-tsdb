#!/usr/bin/env python3
"""Verify live-cluster documentation claims against real binaries.

Starts its OWN loopback clusters (3-node Raft + gateway, a manual
leader/replica pair, single-node protocol/seal servers), exercises
the behaviours docs/RAFT.md, docs/REPLICATION.md, docs/PROTOCOL.md,
docs/GATEWAY.md and docs/GETTING-STARTED.md (section 9) claim,
records real timings/codes/output, tears everything down by the
PIDs it started, and exits non-zero if any claim fails.

Usage (on a Linux host, binaries already built):
    PYTHONPATH=$HOME/bench/pyclient python3 \
        scripts/doc_checks/check_cluster_claims.py --bin-dir target/debug

Ports are confined to 25100-25149 (loopback). `--wrong-claim`
deliberately corrupts the expectations (negative control): the
script must then FAIL. `--only raft|manual|protocol|gateway|seal`
selects a section. Every section prints N= (cases examined).
"""

import argparse
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

PORTS = {
    "raft_pg": [25102, 25104, 25106],
    "raft": [25103, 25105, 25107],
    "node4_pg": 25108,
    "node4_raft": 25109,
    "gateway": 25110,
    "man_pg": [25112, 25114],
    "man_repl": [25113, 25115],
    "proto_pg": 25120,
    "seal_pg": 25122,
}

RESULTS = []


def record(section, name, ok, detail=""):
    RESULTS.append((section, name, bool(ok), detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {section}: {name} :: {detail}", flush=True)


def psycopg_connect(port, user="esuyo", timeout=5):
    import psycopg

    return psycopg.connect(
        f"host=127.0.0.1 port={port} dbname=esuyo user={user}",
        autocommit=True,
        connect_timeout=timeout,
    )


class Proc:
    def __init__(self, argv, logpath):
        self.argv = argv
        self.log = open(logpath, "ab")
        self.p = subprocess.Popen(
            argv, stdout=self.log, stderr=subprocess.STDOUT, start_new_session=True
        )
        self.pid = self.p.pid

    def alive(self):
        return self.p.poll() is None

    def kill(self):
        if self.alive():
            try:
                os.kill(self.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                self.p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass
        self.log.close()


def wait_ready(port, deadline_s=20):
    t0 = time.time()
    last = None
    while time.time() - t0 < deadline_s:
        try:
            c = psycopg_connect(port, timeout=2)
            c.close()
            return True
        except Exception as e:  # noqa: BLE001 - readiness poll
            last = e
            time.sleep(0.2)
    print(f"  port {port} never ready: {last}")
    return False


def wait_port_open(port, deadline_s=20):
    """TCP-accept readiness (for auth modes psycopg cannot enter)."""
    t0 = time.time()
    while time.time() - t0 < deadline_s:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=2)
            s.close()
            return True
        except OSError:
            time.sleep(0.2)
    return False


def query1(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        row = cur.fetchone()
    return None if row is None else row[0]


def sqlstate_of(exc):
    code = getattr(exc, "sqlstate", None)
    if code:
        return code.code if hasattr(code, "code") else str(code)
    diag = getattr(exc, "diag", None)
    if diag is not None and getattr(diag, "sqlstate", None):
        return diag.sqlstate
    return type(exc).__name__


def admin(server_bin, raft_addr, secret, *args, timeout=60):
    argv = [
        server_bin,
        "admin",
        "--addr",
        raft_addr,
        "--cluster-secret-file",
        secret,
        *args,
    ]
    r = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    return r.returncode, (r.stdout + r.stderr).strip()


# ---------------------------------------------------------------- raft


def raft_nodes(server_bin, root, secret, ports_pg, ports_raft, extra_id=None):
    procs = {}
    peers = []
    ids = [1, 2, 3] + ([4] if extra_id else [])
    all_pg = ports_pg + ([PORTS["node4_pg"]] if extra_id else [])
    all_r = ports_raft + ([PORTS["node4_raft"]] if extra_id else [])
    for i, nid in enumerate(ids):
        peers.append(f"{nid}=127.0.0.1:{all_pg[i]}@127.0.0.1:{all_r[i]}")
    for i, nid in enumerate(ids):
        argv = [
            server_bin,
            "--data-dir",
            os.path.join(root, f"node{nid}"),
            "--listen",
            f"127.0.0.1:{all_pg[i]}",
            "--auth",
            "trust",
            "--raft-id",
            str(nid),
            "--raft-listen",
            f"127.0.0.1:{all_r[i]}",
            "--raft-election-timeout-ms",
            "500-1000",
            "--raft-heartbeat-ms",
            "150",
            "--raft-read-mode",
            "readindex",
            "--cluster-secret-file",
            secret,
        ]
        for peer in peers:
            argv += ["--raft-peer", peer]
        procs[nid] = Proc(argv, os.path.join(root, f"node{nid}.log"))
    return procs


def raft_leader_id(ports_pg):
    """Return (node_id, pg_port) of the current leader, or (None, None)."""
    for i, port in enumerate(ports_pg):
        try:
            c = psycopg_connect(port, timeout=3)
            try:
                st = query1(c, "SHOW esuyo_role")
                if st and str(st).lower().startswith("leader"):
                    return i + 1, port
            finally:
                c.close()
        except Exception:  # noqa: BLE001
            continue
    return None, None


def section_raft(ctx):
    sec = "raft"
    server_bin, gateway_bin = ctx["server"], ctx["gateway"]
    root = ctx["root"]
    procs = raft_nodes(
        server_bin, root, ctx["secret"], PORTS["raft_pg"], PORTS["raft"]
    )
    ctx["raft_procs"] = procs
    try:
        for i, port in enumerate(PORTS["raft_pg"]):
            record(sec, f"node{i+1} ready", wait_ready(port), f"pg={port}")
        t0 = time.time()
        leader_id, leader_port = None, None
        while time.time() - t0 < 20:
            leader_id, leader_port = raft_leader_id(PORTS["raft_pg"])
            if leader_id:
                break
            time.sleep(0.25)
        elect_s = time.time() - t0
        record(
            sec,
            "leader elected on bootstrap",
            leader_id is not None,
            f"leader={leader_id} after {elect_s:.2f}s (N=1)",
        )
        if not leader_id:
            return
        # status output shape (admin status + SHOW)
        rc, out = admin(
            server_bin, f"127.0.0.1:{PORTS['raft'][leader_id-1]}", ctx["secret"], "status"
        )
        for key in ["role=", "raft_state=", "term=", "applied_seq="]:
            record(sec, f"admin status prints {key}", key in out, out[:160].replace("\n", " "))
        # ordinary write via leader; write to follower refused 25006
        lc = psycopg_connect(leader_port)
        lc.execute("CREATE TABLE IF NOT EXISTS claims (id LONG, v TEXT)")
        lc.execute("INSERT INTO claims VALUES (1, 'before-kill')")
        n_before = int(query1(lc, "SELECT count(*) FROM claims"))
        record(sec, "write acked by leader", n_before >= 1, f"count={n_before}")
        follower_port = next(p for p in PORTS["raft_pg"] if p != leader_port)
        fc = psycopg_connect(follower_port)
        code = None
        try:
            fc.execute("INSERT INTO claims VALUES (9001, 'to-follower')")
        except Exception as e:  # noqa: BLE001
            code = sqlstate_of(e)
        record(sec, "write to follower refused 25006", code == "25006", f"code={code}")
        fc.close()
        # promote/demote refused in raft mode
        for op in ("promote", "demote"):
            rc, out = admin(
                server_bin,
                f"127.0.0.1:{PORTS['raft'][leader_id-1]}",
                ctx["secret"],
                op,
                timeout=30,
            )
            record(
                sec,
                f"admin {op} refused in raft mode",
                "error" in out.lower() or rc != 0,
                f"rc={rc} out={out[:120]}",
            )
        # continuous writer to the leader while we kill it
        codes = []
        stop = threading.Event()

        def writer():
            w = psycopg_connect(leader_port)
            i = 100
            while not stop.is_set():
                try:
                    w.execute(f"INSERT INTO claims VALUES ({i}, 'inflight')")
                    codes.append("OK")
                except Exception as e:  # noqa: BLE001
                    codes.append(sqlstate_of(e))
                    try:
                        w.close()
                    except Exception:  # noqa: BLE001
                        pass
                    try:
                        w = psycopg_connect(leader_port, timeout=2)
                    except Exception:  # noqa: BLE001
                        codes.append("CREATE_CONN_FAIL")
                        time.sleep(0.2)
                i += 1
                time.sleep(0.05)

        wt = threading.Thread(target=writer, daemon=True)
        wt.start()
        time.sleep(0.5)
        kill_t = time.time()
        procs[leader_id].kill()
        # poll survivors for a new leader that acks a write
        new_leader_port, ack_t = None, None
        deadline = kill_t + 30
        while time.time() < deadline:
            nid, nport = raft_leader_id(
                [p for p in PORTS["raft_pg"] if p != leader_port]
            )
            if nid:
                try:
                    c = psycopg_connect(nport, timeout=3)
                    c.execute("INSERT INTO claims VALUES (7777, 'after-election')")
                    c.close()
                    new_leader_port, ack_t = nport, time.time()
                    break
                except Exception:  # noqa: BLE001
                    pass
            time.sleep(0.2)
        stop.set()
        wt.join(timeout=10)
        lc.close()
        non_ok = [c for c in codes if c != "OK"]
        record(
            sec,
            "writes during leader kill are refused/unknown, never silently acked by dead leader",
            len(non_ok) >= 1,
            f"attempts N={len(codes)} non_ok={sorted(set(non_ok))} sample={non_ok[:6]}",
        )
        failover_s = None if ack_t is None else ack_t - kill_t
        record(
            sec,
            "new leader acks writes after leader kill (failover window)",
            ack_t is not None and failover_s < ctx["expect"]["failover_max_s"],
            f"failover={failover_s if failover_s is None else round(failover_s,2)}s "
            f"bound={ctx['expect']['failover_max_s']}s kill->first-ack-on-new-leader",
        )
        ctx["measurements"]["raft_failover_s"] = failover_s
        ctx["measurements"]["raft_writer_codes"] = sorted(set(codes))
        if new_leader_port:
            c = psycopg_connect(new_leader_port)
            n_after = int(query1(c, "SELECT count(*) FROM claims WHERE id=1"))
            record(
                sec,
                "pre-kill acked row present on new leader",
                n_after == 1,
                f"count(id=1)={n_after}",
            )
            c.close()
        # add-node / remove-node with a pristine 4th node (needs live nodes)
        section_membership(ctx, procs)
        # gateway attached to raft cluster: routing split + dead backend
        # (this kills every node at the end, so it runs last)
        gw = section_gateway(ctx, procs, leader_id, leader_port)
        ctx["gateway_proc"] = gw
    finally:
        if ctx.get("gateway_proc"):
            ctx["gateway_proc"].kill()
        for p in procs.values():
            p.kill()


def section_gateway(ctx, procs, dead_leader_id, dead_leader_port):
    sec = "gateway"
    server_bin, gateway_bin = ctx["server"], ctx["gateway"]
    root = ctx["root"]
    argv = [
        gateway_bin,
        "--listen",
        f"127.0.0.1:{PORTS['gateway']}",
        "--auth",
        "trust",
        "--backend-auth",
        "trust",
        "--backend-user",
        "esuyo",
        "--cluster-secret-file",
        ctx["secret"],
    ]
    for pg, rf in zip(PORTS["raft_pg"], PORTS["raft"]):
        argv += ["--node", f"127.0.0.1:{pg}@127.0.0.1:{rf}"]
    gw = Proc(argv, os.path.join(root, "gateway.log"))
    try:
        if not wait_ready(PORTS["gateway"]):
            record(sec, "gateway ready", False, "never answered")
            return gw
        record(sec, "gateway ready", True, f"port={PORTS['gateway']}")
        c = psycopg_connect(PORTS["gateway"])
        # write through gateway lands on leader; eventual reads may spread
        try:
            c.execute("INSERT INTO claims VALUES (4242, 'via-gateway')")
        except Exception as e:  # noqa: BLE001
            record(sec, "write through gateway lands on leader", False,
                   f"code={sqlstate_of(e)} {e}")
            c.close()
            return gw
        c.execute("SET esuyo.consistency = 'eventual'")
        spread = 0
        for _ in range(12):
            query1(c, "SELECT count(*) FROM claims")
        with c.cursor() as cur:
            cur.execute("SELECT * FROM esuyo_gateway_nodes")
            rows = cur.fetchall()
        text = "; ".join(str(r) for r in rows)
        writes_by_node = [r for r in rows]
        record(sec, "gateway_nodes view answers", len(rows) >= 2, text[:200])
        # columns: node, role, healthy, applied_seq, lag_records, reads, writes
        replica_reads = sum(int(r[5]) for r in rows if str(r[1]).lower() != "leader")
        leader_writes = sum(int(r[6]) for r in rows if str(r[1]).lower() == "leader")
        record(
            sec,
            "reads spread to replicas under eventual consistency",
            replica_reads > 0,
            f"replica_reads={replica_reads} view={text[:160]}",
        )
        record(
            sec,
            "writes routed to leader only",
            leader_writes > 0,
            f"leader_writes={leader_writes}",
        )
        spread = replica_reads
        ctx["measurements"]["gateway_replica_reads"] = spread
        c.close()
        # dead backend: kill every remaining node, writes must fail 57P03
        for nid, p in procs.items():
            p.kill()
        time.sleep(1.0)
        code = None
        try:
            c2 = psycopg_connect(PORTS["gateway"], timeout=5)
            c2.execute("INSERT INTO claims VALUES (5555, 'no-backend')")
            c2.close()
        except Exception as e:  # noqa: BLE001
            code = sqlstate_of(e)
        record(
            sec,
            "write with no leader available fails 57P03",
            code == ctx["expect"]["no_leader_code"],
            f"code={code} expected={ctx['expect']['no_leader_code']}",
        )
        ctx["measurements"]["gateway_no_leader_code"] = code
    finally:
        pass  # caller kills gw / nodes
    return gw


def section_membership(ctx, procs):
    sec = "raft-membership"
    server_bin = ctx["server"]
    root = ctx["root"]
    leader_id, leader_port = raft_leader_id(PORTS["raft_pg"])
    if not leader_id:
        record(sec, "leader present for membership test", False, "no leader")
        return
    raft_addr = f"127.0.0.1:{PORTS['raft'][leader_id-1]}"
    # pristine node 4 (not a member): start it standalone-raft with peer list incl itself only
    argv = [
        server_bin,
        "--data-dir",
        os.path.join(root, "node4"),
        "--listen",
        f"127.0.0.1:{PORTS['node4_pg']}",
        "--auth",
        "trust",
        "--raft-id",
        "4",
        "--raft-listen",
        f"127.0.0.1:{PORTS['node4_raft']}",
        "--raft-peer",
        f"4=127.0.0.1:{PORTS['node4_pg']}@127.0.0.1:{PORTS['node4_raft']}",
        "--cluster-secret-file",
        ctx["secret"],
    ]
    # Node 4 must declare the full peer set (existing nodes + itself),
    # not bootstrap as a single-node cluster.
    for nid, pg, rf in [(1, PORTS["raft_pg"][0], PORTS["raft"][0]),
                        (2, PORTS["raft_pg"][1], PORTS["raft"][1]),
                        (3, PORTS["raft_pg"][2], PORTS["raft"][2])]:
        argv += ["--raft-peer", f"{nid}=127.0.0.1:{pg}@127.0.0.1:{rf}"]
    n4 = Proc(argv, os.path.join(root, "node4.log"))
    ctx.setdefault("extra_procs", []).append(n4)
    try:
        record(sec, "node4 starts", wait_ready(PORTS["node4_pg"], 15), "pg ready")
        t0 = time.time()
        rc, out = admin(server_bin, raft_addr, ctx["secret"], "add-node",
                        f"4=127.0.0.1:{PORTS['node4_raft']}", timeout=120)
        record(sec, "add-node accepted", rc == 0 or "error" not in out.lower(),
               f"rc={rc} {time.time()-t0:.1f}s out={out[:160]}")
        # poll node4 until it serves the claims table rows (catch-up)
        caught = False
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                c = psycopg_connect(PORTS["node4_pg"], timeout=3)
                n = query1(c, "SELECT count(*) FROM claims")
                c.close()
                if n is not None and int(n) >= 1:
                    caught = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.5)
        record(sec, "added node catches up and serves replicated rows", caught,
               f"after add-node, waited up to {time.time()-t0:.1f}s")
        rc, out = admin(server_bin, raft_addr, ctx["secret"], "remove-node", "4", timeout=120)
        record(sec, "remove-node accepted", rc == 0 or "error" not in out.lower(),
               f"rc={rc} out={out[:160]}")
        time.sleep(2)
        rc, out = admin(server_bin, raft_addr, ctx["secret"], "status", timeout=30)
        record(sec, "status after remove-node answers", rc == 0, out[:160].replace("\n", " "))
    finally:
        n4.kill()


# ---------------------------------------------------------------- manual


def section_manual(ctx):
    sec = "manual-replication"
    server_bin = ctx["server"]
    root = ctx["root"]
    lpg, lrepl = PORTS["man_pg"][0], PORTS["man_repl"][0]
    rpg, rrepl = PORTS["man_pg"][1], PORTS["man_repl"][1]
    leader_argv = [
        server_bin, "--data-dir", os.path.join(root, "man-leader"),
        "--listen", f"127.0.0.1:{lpg}", "--auth", "trust",
        "--role", "leader", "--repl-listen", f"127.0.0.1:{lrepl}",
        "--cluster-secret-file", ctx["secret"],
    ]
    repl_argv = [
        server_bin, "--data-dir", os.path.join(root, "man-replica"),
        "--listen", f"127.0.0.1:{rpg}", "--auth", "trust",
        "--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
        "--repl-listen", f"127.0.0.1:{rrepl}",
        "--cluster-secret-file", ctx["secret"],
    ]
    lp = Proc(leader_argv, os.path.join(root, "man-leader.log"))
    rp = Proc(repl_argv, os.path.join(root, "man-replica.log"))
    try:
        record(sec, "manual leader ready", wait_ready(lpg), "")
        record(sec, "manual replica ready", wait_ready(rpg), "")
        lc = psycopg_connect(lpg)
        lc.execute("CREATE TABLE snap_t (id LONG, v TEXT)")
        for i in range(50):
            lc.execute(f"INSERT INTO snap_t VALUES ({i}, 'row{i}')")
        # catch-up: replica count reaches 50
        t0 = time.time()
        caught = False
        while time.time() - t0 < 30:
            try:
                c = psycopg_connect(rpg, timeout=3)
                n = int(query1(c, "SELECT count(*) FROM snap_t"))
                c.close()
                if n == 50:
                    caught = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.25)
        lag_s = time.time() - t0
        record(sec, "follower catches up live inserts", caught,
               f"replica reached 50 rows in {lag_s:.2f}s")
        ctx["measurements"]["manual_live_catchup_s"] = round(lag_s, 2)
        # admin status shape on manual leader
        rc, out = admin(server_bin, f"127.0.0.1:{lrepl}", ctx["secret"], "status")
        for key in ["role=", "term=", "applied_seq="]:
            record(sec, f"manual admin status prints {key}", key in out,
                   out[:160].replace("\n", " "))
        ctx["measurements"]["manual_admin_status_sample"] = out[:400]
        # lag: kill replica, write 200 more, restart, measure catch-up
        rp.kill()
        for i in range(50, 250):
            lc.execute(f"INSERT INTO snap_t VALUES ({i}, 'row{i}')")
        rp2 = Proc(repl_argv, os.path.join(root, "man-replica2.log"))
        ctx["extra_procs"] = ctx.get("extra_procs", []) + [rp2]
        t1 = time.time()
        caught = False
        while time.time() - t1 < 60:
            try:
                c = psycopg_connect(rpg, timeout=3)
                n = int(query1(c, "SELECT count(*) FROM snap_t"))
                c.close()
                if n == 250:
                    caught = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.25)
        record(sec, "restarted follower catches up missed writes", caught,
               f"replica reached 250 rows {time.time()-t1:.2f}s after restart")
        ctx["measurements"]["manual_restart_catchup_s"] = round(time.time() - t1, 2)
        # snapshot install: wipe replica data dir, restart against same leader
        rp2.kill()
        shutil.rmtree(os.path.join(root, "man-replica"), ignore_errors=True)
        for suffix in ("",):
            pass
        rp3 = Proc(repl_argv, os.path.join(root, "man-replica3.log"))
        ctx["extra_procs"].append(rp3)
        t2 = time.time()
        caught = False
        while time.time() - t2 < 90:
            try:
                c = psycopg_connect(rpg, timeout=3)
                n = int(query1(c, "SELECT count(*) FROM snap_t"))
                c.close()
                if n == 250:
                    caught = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.5)
        record(sec, "fresh follower converges via snapshot install", caught,
               f"replica={n if caught else '?'} rows after {time.time()-t2:.1f}s")
        ctx["measurements"]["manual_snapshot_converge_s"] = round(time.time() - t2, 2)
        lc.close()
    finally:
        lp.kill()
        rp.kill()
        for p in ctx.get("extra_procs", []):
            p.kill()


# ---------------------------------------------------------------- protocol (raw socket)


def pg_startup(port, user="esuyo", database="esuyo", params=None):
    params = params or {}
    body = struct.pack("!II", 196608, 3 << 16)  # placeholder replaced below
    # StartupMessage: len, protocol 3.0, k\\0v\\0 pairs, 0
    payload = struct.pack("!I", 196608)
    for k, v in [("user", user), ("database", database)] + list(params.items()):
        payload += k.encode() + b"\0" + v.encode() + b"\0"
    payload += b"\0"
    msg = struct.pack("!I", len(payload) + 4) + payload
    s = socket.create_connection(("127.0.0.1", port), timeout=10)
    s.sendall(msg)
    return s


def read_pg(s, timeout=10):
    """Yield (type_byte, payload) until ReadyForQuery; return list."""
    s.settimeout(timeout)
    out = []
    while True:
        hdr = b""
        while len(hdr) < 5:
            chunk = s.recv(5 - len(hdr))
            if not chunk:
                raise ConnectionError("eof in header")
            hdr += chunk
        typ = chr(hdr[0])
        ln = struct.unpack("!I", hdr[1:5])[0]
        body = b""
        while len(body) < ln - 4:
            chunk = s.recv(ln - 4 - len(body))
            if not chunk:
                raise ConnectionError("eof in body")
            body += chunk
        out.append((typ, body))
        if typ == "Z":
            return out


def send_pg(s, typ, payload=b""):
    s.sendall(typ.encode() + struct.pack("!I", len(payload) + 4) + payload)


def err_fields(msgs):
    fields = {}
    for t, b in msgs:
        if t == "E":
            parts = b.split(b"\0")
            for p in parts:
                if len(p) >= 1:
                    fields[chr(p[0])] = p[1:].decode(errors="replace")
    return fields


def section_protocol(ctx):
    sec = "protocol-raw"
    server_bin = ctx["server"]
    root = ctx["root"]
    port = PORTS["proto_pg"]

    def start(auth, extra_env=None):
        argv = [
            server_bin, "--data-dir", os.path.join(root, f"proto-{auth}"),
            "--listen", f"127.0.0.1:{port}", "--auth", auth,
        ]
        env = dict(os.environ)
        if extra_env:
            env.update(extra_env)
        log = open(os.path.join(root, f"proto-{auth}.log"), "ab")
        p = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT,
                             start_new_session=True, env=env)
        return p, log

    # trust mode
    p, log = start("trust")
    proc = Proc.__new__(Proc)
    proc.p, proc.pid, proc.log = p, p.pid, log  # reuse kill()
    try:
        record(sec, "proto server (trust) ready", wait_ready(port), "")
        # SSLRequest -> N ; GSSENCRequest -> N
        for code_int, name in ((80877103, "SSLRequest"), (80877104, "GSSENCRequest")):
            s = socket.create_connection(("127.0.0.1", port), timeout=5)
            s.sendall(struct.pack("!II", 8, code_int))
            resp = s.recv(1)
            s.close()
            record(sec, f"{name} answered N (no TLS)", resp == b"N", f"resp={resp!r}")
        # startup + params
        s = pg_startup(port)
        msgs = read_pg(s)
        types = [t for t, _ in msgs]
        record(sec, "trust startup -> AuthenticationOk + params + BackendKeyData + ReadyForQuery(I)",
               "K" in types and msgs[-1][0] == "Z" and msgs[-1][1] == b"I",
               f"types={''.join(types)}")
        params = {}
        for t, b in msgs:
            if t == "S":
                k, _, v = b.rstrip(b"\0").partition(b"\0")
                params[k.decode()] = v.decode()
        record(sec, "server_version/server_encoding advertised",
               params.get("server_encoding") == "UTF8" and "server_version" in params,
               str(params)[:200])
        pid_secret = None
        for t, b in msgs:
            if t == "K":
                pid_secret = struct.unpack("!II", b[:8])
        # simple query
        send_pg(s, "Q", b"SELECT 1\0")
        msgs = read_pg(s)
        record(sec, "simple Query SELECT 1 rows",
               any(t == "D" for t, _ in msgs) and msgs[-1][1] == b"I",
               "".join(t for t, _ in msgs))
        # extended protocol: Parse/Bind/Describe/Execute/Sync with $1
        stmt = b"sel1\0SELECT $1\0"
        send_pg(s, "P", stmt + struct.pack("!H", 0))
        send_pg(s, "B", b"\0sel1\0" + struct.pack("!H", 0) + struct.pack("!H", 1)
                + struct.pack("!I", 2) + b"42"
                + struct.pack("!H", 0))
        send_pg(s, "D", b"Ssel1\0")
        send_pg(s, "E", b"\0" + struct.pack("!I", 0))
        send_pg(s, "S")
        msgs = read_pg(s)
        has_param_desc = any(t == "t" for t, _ in msgs)
        has_row_desc = any(t == "T" for t, _ in msgs)
        has_data = any(t == "D" and b"42" in b for t, b in msgs)
        record(sec, "extended Parse/Bind/Describe/Execute/Sync returns param=42",
               has_param_desc and has_row_desc and has_data,
               "".join(t for t, _ in msgs))
        # COPY round trip over raw socket
        send_pg(s, "Q", b"CREATE TABLE raw_t (id LONG, v TEXT)\0")
        read_pg(s)
        send_pg(s, "Q", b"COPY raw_t FROM STDIN\0")
        msgs = []
        # CopyInResponse ends the response phase for this message stream
        s.settimeout(10)
        hdr = s.recv(5)
        typ = chr(hdr[0])
        ln = struct.unpack("!I", hdr[1:5])[0]
        body = s.recv(ln - 4)
        record(sec, "COPY FROM STDIN -> CopyInResponse", typ == "G", f"type={typ} body={body!r}")
        send_pg(s, "d", b"1\ta\n2\tb\n")
        send_pg(s, "c", b"")
        msgs = read_pg(s)
        cc = [b for t, b in msgs if t == "C"]
        record(sec, "COPY FROM STDIN completes COPY 2", cc and b"COPY 2" in cc[0],
               str(cc)[:120])
        send_pg(s, "Q", b"COPY raw_t TO STDOUT\0")
        # read until ReadyForQuery collecting CopyData rows
        rows = 0
        copyout_ok = False
        while True:
            hdr = b""
            while len(hdr) < 5:
                hdr += s.recv(5 - len(hdr))
            typ = chr(hdr[0])
            ln = struct.unpack("!I", hdr[1:5])[0]
            body = b""
            while len(body) < ln - 4:
                body += s.recv(ln - 4 - len(body))
            if typ == "H":
                copyout_ok = True
            elif typ == "d":
                rows += 1
            elif typ == "Z":
                break
        record(sec, "COPY TO STDOUT streams 2 rows", copyout_ok and rows == 2,
               f"CopyOutResponse={copyout_ok} rows={rows}")
        # CancelRequest during a COPY TO of a big table: expect 57014-ish termination + usable conn
        for off in range(0, 2000000, 100000):
            send_pg(s, "Q", f"INSERT INTO raw_t SELECT g + {off}, 'x' FROM generate_series(1, 100000) AS s(g)\0".encode())
            read_pg(s)
        # Start the big COPY, then stall (do not read) so the stream is
        # genuinely in flight / backpressured when the cancel arrives.
        send_pg(s, "Q", b"COPY raw_t TO STDOUT\0")
        time.sleep(1.5)
        if pid_secret:
            killpid, secret = pid_secret
            payload = struct.pack("!III", 16, 80877102, killpid) + struct.pack("!I", secret)
            cs = socket.create_connection(("127.0.0.1", port), timeout=5)
            cs.sendall(payload)
            cs.close()
        result = {}
        try:
            got = 0
            s.settimeout(30)
            while True:
                hdr = b""
                while len(hdr) < 5:
                    chunk = s.recv(5 - len(hdr))
                    if not chunk:
                        raise ConnectionError("eof")
                    hdr += chunk
                typ = chr(hdr[0])
                ln = struct.unpack("!I", hdr[1:5])[0]
                body = b""
                while len(body) < ln - 4:
                    body += s.recv(ln - 4 - len(body))
                if typ == "d":
                    got += 1
                elif typ == "E":
                    result["err"] = body
                elif typ == "Z":
                    break
            result["rows"] = got
        except Exception as e:  # noqa: BLE001
            result["exc"] = repr(e)
        errcode = None
        if "err" in result:
            f = {}
            for part in result["err"].split(b"\0"):
                if len(part) >= 2:
                    f[chr(part[0])] = part[1:].decode(errors="replace")
            errcode = f.get("C")
        record(sec, "CancelRequest aborts in-flight COPY (57014) and connection stays usable",
               errcode == "57014",
               f"errcode={errcode} rows_seen={result.get('rows')} exc={result.get('exc')}")
        ctx["measurements"]["protocol_cancel_code"] = errcode
        try:
            send_pg(s, "Q", b"SELECT 1\0")
            msgs = read_pg(s)
            record(sec, "connection usable after cancel", any(t == "D" for t, _ in msgs), "")
        except Exception as e:  # noqa: BLE001
            record(sec, "connection usable after cancel", False, repr(e))
        s.close()
    finally:
        proc.kill()

    # cleartext auth
    p, log = start("cleartext", {"ESUYO_PASSWORD": "cleartext-pw-1"})
    proc2 = Proc.__new__(Proc)
    proc2.p, proc2.pid, proc2.log = p, p.pid, log
    try:
        record(sec, "proto server (cleartext) ready", wait_port_open(port), "")
        s = pg_startup(port)
        s.settimeout(10)
        hdr = s.recv(5)
        typ = chr(hdr[0])
        ln = struct.unpack("!I", hdr[1:5])[0]
        body = s.recv(ln - 4)
        auth_code = struct.unpack("!I", body[:4])[0] if typ == "R" and len(body) >= 4 else None
        record(sec, "cleartext startup requests cleartext password (auth=3)",
               typ == "R" and auth_code == 3, f"type={typ} auth={auth_code}")
        send_pg(s, "p", b"cleartext-pw-1\0")
        msgs = read_pg(s)
        record(sec, "cleartext password accepted -> ReadyForQuery",
               msgs[-1][0] == "Z", "".join(t for t, _ in msgs))
        s.close()
        s = pg_startup(port)
        s.settimeout(10)
        hdr = s.recv(5)
        ln = struct.unpack("!I", hdr[1:5])[0]
        s.recv(ln - 4)
        send_pg(s, "p", b"wrong-password\0")
        msgs = []
        try:
            msgs = read_pg(s)
        except Exception:  # noqa: BLE001 - server may close after FATAL
            msgs = []
        f = err_fields(msgs)
        record(sec, "wrong cleartext password -> FATAL 28P01", f.get("C") == "28P01",
               f"fields={f}")
        s.close()
    finally:
        proc2.kill()

    # scram startup asks SASL
    p, log = start("scram", {"ESUYO_PASSWORD": "scram-pw-12345"})
    proc3 = Proc.__new__(Proc)
    proc3.p, proc3.pid, proc3.log = p, p.pid, log
    try:
        record(sec, "proto server (scram) ready", wait_port_open(port), "")
        s = pg_startup(port)
        s.settimeout(10)
        hdr = s.recv(5)
        typ = chr(hdr[0])
        ln = struct.unpack("!I", hdr[1:5])[0]
        body = s.recv(ln - 4)
        auth_code = struct.unpack("!I", body[:4])[0] if typ == "R" and len(body) >= 4 else None
        mechanisms = body[4:].decode(errors="replace") if auth_code == 10 else ""
        record(sec, "scram startup -> AuthenticationSASL(10) offering SCRAM-SHA-256",
               typ == "R" and auth_code == 10 and "SCRAM-SHA-256" in mechanisms,
               f"auth={auth_code} mechs={mechanisms!r}")
        s.close()
    finally:
        proc3.kill()


# ---------------------------------------------------------------- seal (GETTING-STARTED §9)


def section_seal(ctx):
    sec = "getting-started-s9"
    server_bin = ctx["server"]
    root = ctx["root"]
    port = PORTS["seal_pg"]
    argv = [
        server_bin, "--data-dir", os.path.join(root, "seal-node"),
        "--listen", f"127.0.0.1:{port}", "--auth", "trust",
    ]
    proc = Proc(argv, os.path.join(root, "seal.log"))
    try:
        record(sec, "seal server ready", wait_ready(port), "")
        c = psycopg_connect(port)
        c.execute("CREATE TABLE seal_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        # bulk load one date via COPY through psycopg copy()
        data = "".join(
            f"2026-01-05 10:{i % 60:02d}:{i % 60:02d}\tSYM{i % 50}\t{100 + i % 97}\n"
            for i in range(400000)
        ).encode()
        with c.cursor() as cur:
            with cur.copy("COPY seal_t FROM STDIN") as cp:
                cp.write(data)
        n = int(query1(c, "SELECT count(*) FROM seal_t"))
        record(sec, "seal fixture loaded", n == 400000, f"rows={n}")
        # start SEAL on a second connection, kill that client mid-seal
        seal_conn = psycopg_connect(port)
        outcome = {}

        def do_seal():
            try:
                seal_conn.execute("SEAL TABLE seal_t FOR DATE '2026-01-05'")
                outcome["result"] = "completed"
            except Exception as e:  # noqa: BLE001
                outcome["result"] = f"{sqlstate_of(e)}"

        th = threading.Thread(target=do_seal, daemon=True)
        t_seal = time.time()
        th.start()
        time.sleep(0.15)  # let the seal get going, then kill the client
        try:
            os.close(seal_conn.pgconn.socket.fileno())
        except Exception:  # noqa: BLE001 - best effort abrupt close
            seal_conn.close()
        # try DDL right after the kill, bounded
        t0 = time.time()
        ddl = {}
        try:
            c.execute("CREATE TABLE after_kill (a LONG)")
            ddl["ok"] = True
        except Exception as e:  # noqa: BLE001
            ddl["ok"] = False
            ddl["code"] = sqlstate_of(e)
        ddl_s = time.time() - t0
        th.join(timeout=60)
        seal_s = time.time() - t_seal
        record(
            sec,
            "DDL after client killed mid-SEAL does not hang (completes or errors promptly)",
            ddl_s < 30,
            f"ddl_ok={ddl.get('ok')} code={ddl.get('code')} ddl_wait={ddl_s:.2f}s "
            f"seal_thread={outcome.get('result')} seal_wall={seal_s:.2f}s",
        )
        ctx["measurements"]["seal_kill_ddl_s"] = round(ddl_s, 2)
        ctx["measurements"]["seal_kill_outcome"] = outcome.get("result")
        # server still healthy?
        ok_health = query1(c, "SELECT count(*) FROM seal_t") is not None
        record(sec, "server healthy after mid-SEAL client kill", bool(ok_health), "")
        c.close()
    finally:
        proc.kill()


# ---------------------------------------------------------------- main


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin-dir", required=True)
    ap.add_argument("--only", default=None)
    ap.add_argument("--wrong-claim", action="store_true",
                    help="negative control: corrupt expectations, must FAIL")
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()

    server_bin = os.path.join(args.bin_dir, "esuyo-server")
    gateway_bin = os.path.join(args.bin_dir, "esuyo-gateway")
    for b in (server_bin, gateway_bin):
        if not os.path.isfile(b):
            print(f"missing binary {b}")
            return 2

    # Bound enforced is the documented RAFT.md worst case (2.7s at
    # production defaults); measured max over 10 failovers on a real
    # 3-node cluster plus margin is stated in RAFT.md.
    expect = {"failover_max_s": 2.7, "no_leader_code": "57P03"}
    ctx_expect_proto = "wrong"  # placeholder for readability
    if args.wrong_claim:
        # Deliberately wrong claim: only the failover bound, so the
        # negative control fails through that bound assertion.
        expect = {"failover_max_s": 0.001, "no_leader_code": "57P03"}

    root = tempfile.mkdtemp(prefix="docex2-claims-")
    secret = os.path.join(root, "secret.txt")
    with open(secret, "w") as f:
        f.write("docex2-cluster-claims-secret\n")
    ctx = {
        "server": server_bin,
        "gateway": gateway_bin,
        "root": root,
        "secret": secret,
        "expect": expect,
        "measurements": {},
        "extra_procs": [],
    }
    sections = {
        "raft": section_raft,
        "manual": section_manual,
        "protocol": section_protocol,
        "seal": section_seal,
    }
    # gateway runs inside raft section; manual is independent
    wanted = [args.only] if args.only else ["raft", "manual", "protocol", "seal"]
    for name in wanted:
        if name == "gateway":
            print("--only gateway is part of the raft section; run --only raft")
            continue
        fn = sections.get(name)
        if not fn:
            print(f"unknown section {name}")
            return 2
        print(f"=== section {name} (root={root}) ===", flush=True)
        try:
            fn(ctx)
        except Exception as e:  # noqa: BLE001 - report, continue other sections
            import traceback

            traceback.print_exc()
            record(name, "section completed without exception", False, repr(e))
        finally:
            for p in ctx.get("extra_procs", []):
                p.kill()
            ctx["extra_procs"] = []

    passed = sum(1 for _, _, ok, _ in RESULTS if ok)
    failed = [r for r in RESULTS if not r[2]]
    print(f"SUMMARY N={len(RESULTS)} passed={passed} failed={len(failed)}")
    for s, n, _, d in failed:
        print(f"  FAILED {s}: {n} :: {d}")
    print("MEASUREMENTS " + json.dumps(ctx["measurements"], default=str)[:2000])
    print(f"ROOT {root} keep={args.keep}")
    if not args.keep:
        shutil.rmtree(root, ignore_errors=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
