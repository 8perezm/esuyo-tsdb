#!/usr/bin/env python3
"""Kill/relaunch repro: a SIGKILLed Raft node must restart on its own
data dir, every time.

3-node Raft cluster + gateway, production-style flags (WAL sync =
batch), 1-row INSERTs through the gateway. Each round writes rows,
verifies every acknowledged row is present on all nodes, SIGKILLs a
victim (alternating leader / follower) by PID, relaunches it on its
own data dir and verifies convergence again. Exits 1 as soon as a
relaunched node exits immediately (e.g. the openraft startup error
"Failed to get log entries, expected index: [N, N+64), got
[None, None)") or an acknowledged row is missing.

Env: ESUYO_TARGET (cargo target dir holding release binaries),
ESUYO_RESTART_ROOT (work root), ESUYO_RESTART_ROUNDS (default 30),
ESUYO_RESTART_SEED_ROWS (default 5700; must exceed the 5000-log
snapshot policy so snapshot+purge compaction has happened before
the first kill), ESUYO_RESTART_PER_ROUND (default 20).
Kills only its own processes, by PID.
"""
import hashlib
import hmac as _hmac
import os
import pathlib
import secrets as _secrets
import socket
import struct
import subprocess
import sys
import time

import psycopg

BIN_DIR = pathlib.Path(os.environ.get("ESUYO_TARGET", r"C:\Users\miguel\.cargo\target")) / "release"
EXE_S = str(BIN_DIR / ("esuyo-server.exe" if os.name == "nt" else "esuyo-server"))
EXE_G = str(BIN_DIR / ("esuyo-gateway.exe" if os.name == "nt" else "esuyo-gateway"))
ROOT = pathlib.Path(os.environ.get(
    "ESUYO_RESTART_ROOT", pathlib.Path(__file__).parent / "work_raft_restart"))
PG = {1: 16671, 2: 16672, 3: 16673}
RAFT = {1: 16681, 2: 16682, 3: 16683}
GW = 16691
SECRET = b"raft-restart-repro-secret"
ROUNDS = int(os.environ.get("ESUYO_RESTART_ROUNDS", "30"))
SEED_ROWS = int(os.environ.get("ESUYO_RESTART_SEED_ROWS", "5700"))
PER_ROUND = int(os.environ.get("ESUYO_RESTART_PER_ROUND", "20"))


def dsn(port):
    return f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo connect_timeout=2"


# --- minimal repl-admin client (raft_state probing) -------------------
def _frame(sock, ty, payload):
    buf = struct.pack("<I", len(payload) + 1) + bytes([ty]) + payload
    sock.sendall(buf)


def _exact(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data


def _read_frame(sock):
    (ln,) = struct.unpack("<I", _exact(sock, 4))
    body = _exact(sock, ln)
    return body[0], body[1:]


def _s(text):
    b = text.encode() if isinstance(text, str) else text
    return struct.pack("<I", len(b)) + b


def _mac(key, *parts):
    m = _hmac.new(key, b"", hashlib.sha256)
    for p in parts:
        m.update(p)
    return m.digest()


def admin_status(port, secret):
    s = socket.create_connection(("127.0.0.1", port), timeout=2)
    s.settimeout(2)
    ty, body = _read_frame(s)
    assert ty == 1, ty
    (proto,) = struct.unpack_from("<I", body, 0)
    assert proto == 2, f"expected repl protocol v2, got {proto}"
    nonce_s = body[4:36]
    (term_s,) = struct.unpack_from("<Q", body, 36)
    (nlen,) = struct.unpack_from("<I", body, 44)
    node_s = body[48:48 + nlen].decode()
    node_id = "probe-admin"
    nonce_c = _secrets.token_bytes(32)
    transcript = (struct.pack("<I", proto) + nonce_s + nonce_c
                  + struct.pack("<Q", term_s) + struct.pack("<Q", 0)
                  + _s(node_s) + _s(node_id))
    proof = _mac(secret, b"esuyo-repl-v2/client-proof", transcript)
    hello = (struct.pack("<I", 2) + nonce_c + struct.pack("<Q", 0)
             + _s(node_id) + _s(proof))
    _frame(s, 2, hello)
    ty, body = _read_frame(s)
    assert ty == 3, ty
    (plen,) = struct.unpack_from("<I", body[-36:-32])
    proof_s = body[-32:]
    assert plen == 32, plen
    fields = body[:-36]
    expected = _mac(secret, b"esuyo-repl-v2/server-proof", transcript, fields)
    assert _hmac.compare_digest(expected, proof_s), "server proof mismatch"
    k_c2s = _mac(secret, b"esuyo-repl-v2/client-to-server-key", transcript)
    k_s2c = _mac(secret, b"esuyo-repl-v2/server-to-client-key", transcript)

    def write_secure(ty_, payload, seq):
        ln = 8 + 1 + len(payload) + 32
        mac = _mac(k_c2s, struct.pack("<Q", seq), struct.pack("<I", ln),
                   bytes([ty_]), payload)
        s.sendall(struct.pack("<I", ln) + struct.pack("<Q", seq)
                  + bytes([ty_]) + payload + mac)

    def read_secure():
        (ln,) = struct.unpack("<I", _exact(s, 4))
        head = _exact(s, 9)
        (seq,) = struct.unpack_from("<Q", head, 0)
        assert seq == 0, f"expected seq 0, got {seq}"
        rest = _exact(s, ln - 9)
        payload, mac = rest[:-32], rest[-32:]
        expected_mac = _mac(k_s2c, struct.pack("<Q", seq), struct.pack("<I", ln),
                            head[8:9], payload)
        assert _hmac.compare_digest(expected_mac, mac), "frame MAC mismatch"
        return head[8], payload

    payload = struct.pack("<I", 6) + b"status" + struct.pack("<I", 0)
    write_secure(12, payload, 0)
    ty, body = read_secure()
    assert ty == 13, ty
    (ln,) = struct.unpack("<I", body[:4])
    text = body[4:4 + ln].decode()
    s.close()
    return text


def raft_state_of(text):
    for line in text.splitlines():
        if "raft_state" in line:
            return line.split(":", 1)[-1].strip().split("=")[-1].strip()
    return "?"


def leader_of(alive):
    for nid in alive:
        try:
            st = raft_state_of(admin_status(RAFT[nid], SECRET))
        except Exception:
            continue
        if st == "leader":
            return nid
    return None


def wait_tcp(port, proc, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        rc = proc.poll()
        if rc is not None:
            raise RuntimeError(f"proc exited rc={rc} before port {port} came up")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} never came up")


procs = {}
log_handles = []


def start_node(nid):
    sec = ROOT / "secret.txt"
    args = [
        EXE_S,
        "--data-dir", str(ROOT / f"node{nid}"),
        "--listen", f"127.0.0.1:{PG[nid]}",
        "--auth", "trust",
        "--raft-id", str(nid),
        "--raft-listen", f"127.0.0.1:{RAFT[nid]}",
        "--cluster-secret-file", str(sec),
    ]
    for pid in (1, 2, 3):
        args += ["--raft-peer", f"{pid}=127.0.0.1:{PG[pid]}@127.0.0.1:{RAFT[pid]}"]
    log = open(ROOT / f"node{nid}.log", "ab")
    log_handles.append(log)
    p = subprocess.Popen(args, stdout=log, stderr=log)
    procs[nid] = p
    try:
        wait_tcp(PG[nid], p)
    except RuntimeError as e:
        tail = ""
        try:
            log.flush()
            tail = (ROOT / f"node{nid}.log").read_bytes()[-3000:].decode(errors="replace")
        except Exception:
            pass
        raise RuntimeError(f"node {nid} failed to (re)start: {e}\n--- node{nid}.log tail ---\n{tail}")
    print(f"started node {nid} pid={p.pid}", flush=True)
    return p


def start_gateway():
    sec = ROOT / "secret.txt"
    log = open(ROOT / "gateway.log", "ab")
    log_handles.append(log)
    args = [
        EXE_G,
        "--listen", f"127.0.0.1:{GW}",
        "--auth", "trust",
        "--backend-auth", "trust",
        "--backend-user", "esuyo",
        "--cluster-secret-file", str(sec),
        "--log-routing",
    ]
    for nid in (1, 2, 3):
        args += ["--node", f"127.0.0.1:{PG[nid]}@127.0.0.1:{RAFT[nid]}"]
    gw = subprocess.Popen(args, stdout=log, stderr=log)
    procs["gw"] = gw
    wait_tcp(GW, gw)
    print(f"started gateway pid={gw.pid}", flush=True)
    return gw


def count_sum(port):
    with psycopg.connect(dsn(port), autocommit=True) as c:
        row = c.execute("SELECT count(*), coalesce(sum(n),0) FROM trades").fetchone()
        return int(row[0]), int(row[1])


def wait_converged(want_count, want_sum, timeout=60.0):
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        ok = True
        for nid in (1, 2, 3):
            try:
                last[nid] = count_sum(PG[nid])
            except Exception as e:
                last[nid] = f"err:{e}"
                ok = False
                continue
            if last[nid] != (want_count, want_sum):
                ok = False
        if ok:
            return
        time.sleep(0.5)
    raise RuntimeError(f"nodes did not converge: want count={want_count} sum={want_sum}, got {last}")


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    (ROOT / "secret.txt").write_bytes(SECRET)
    try:
        for nid in (1, 2, 3):
            start_node(nid)
        start_gateway()

        # Find leader directly (CREATE TABLE succeeds only there).
        leader = None
        t_end = time.time() + 60
        while time.time() < t_end and leader is None:
            for nid in (1, 2, 3):
                try:
                    with psycopg.connect(dsn(PG[nid]), autocommit=True) as c:
                        c.execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
                    leader = nid
                    break
                except Exception as e:
                    if "already exists" in str(e):
                        leader = nid
                        break
                    time.sleep(0.2)
        if leader is None:
            print("FAIL: no leader found", flush=True)
            return 1
        print(f"leader = node {leader}", flush=True)

        acked = 0          # rows whose INSERT returned success via gateway
        acked_sum = 0

        def write_rows(k):
            nonlocal acked, acked_sum
            with psycopg.connect(dsn(GW), autocommit=True) as c:
                for _ in range(k):
                    n = acked + 1
                    c.execute(f"INSERT INTO trades VALUES ('2026-12-11 10:00:00', {n})")
                    # Only reached when the gateway acks the write.
                    acked = n
                    acked_sum += n

        print(f"seeding {SEED_ROWS} rows (past the 5000-log snapshot policy)...", flush=True)
        write_rows(SEED_ROWS)
        wait_converged(acked, acked_sum)
        print(f"seed converged: {acked} acked rows on all nodes", flush=True)

        for rnd in range(1, ROUNDS + 1):
            write_rows(PER_ROUND)
            wait_converged(acked, acked_sum)

            alive = [nid for nid in (1, 2, 3) if procs[nid].poll() is None]
            cur_leader = leader_of(alive)
            if rnd % 2 == 1:
                victim = cur_leader
                kind = "leader"
            else:
                followers = [n for n in alive if n != cur_leader]
                victim = followers[0] if followers else cur_leader
                kind = "follower"
            if victim is None:
                print(f"round {rnd}: FAIL no victim (leader={cur_leader} alive={alive})", flush=True)
                return 1
            print(f"round {rnd}: SIGKILL node {victim} ({kind}, pid={procs[victim].pid}) "
                  f"acked={acked}", flush=True)
            procs[victim].kill()   # SIGKILL by PID (own process only)
            procs[victim].wait()
            del procs[victim]

            if kind == "leader":
                t_end = time.time() + 30
                new_leader = None
                while time.time() < t_end and new_leader is None:
                    new_leader = leader_of([n for n in (1, 2, 3) if n != victim])
                    if new_leader is None:
                        time.sleep(0.2)
                print(f"round {rnd}: failover leader = {new_leader}", flush=True)
                if new_leader is None:
                    print(f"round {rnd}: FAIL no failover within 30s", flush=True)
                    return 1

            start_node(victim)     # raises with log tail if it exits immediately
            wait_converged(acked, acked_sum)
            print(f"round {rnd}: PASSED (node {victim} restarted, all {acked} acked rows present)", flush=True)

        print(f"ALL {ROUNDS} KILL/RELAUNCH ROUNDS PASSED; acked={acked} rows verified on all nodes", flush=True)
        return 0
    except Exception as e:
        print(f"FAIL: {e}", flush=True)
        return 1
    finally:
        for p in list(procs.values()):
            try:
                p.kill()
            except Exception:
                pass
        for h in log_handles:
            try:
                h.close()
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(main())
