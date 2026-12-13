#!/usr/bin/env python3
"""Phase 7f Bug #23 repro: failover unavailability with REAL binaries
and DEFAULT flags (3 esuyo-server Raft nodes + esuyo-gateway). Kills
the leader (SIGKILL equivalent) while a probe thread inserts single
rows through the gateway; a second thread probes nodes directly to
timestamp the election. Reports kill -> elected -> first gateway ack.
Kills its own processes by PID."""
import os
import pathlib
import subprocess
import sys
import threading
import time

import psycopg

BIN_DIR = pathlib.Path(os.environ.get("ESUYO_TARGET", r"C:\Users\miguel\.cargo\target")) / "release"
EXE_S = str(BIN_DIR / ("esuyo-server.exe" if os.name == "nt" else "esuyo-server"))
EXE_G = str(BIN_DIR / ("esuyo-gateway.exe" if os.name == "nt" else "esuyo-gateway"))
ROOT = pathlib.Path(os.environ.get(
    "ESUYO_FAILOVER_ROOT", pathlib.Path(__file__).parent / "work_raft_failover"))
PG = {1: 16571, 2: 16572, 3: 16573}
RAFT = {1: 16581, 2: 16582, 3: 16583}
GW = 16591
SECRET = b"7f-failover-repro-secret"


def dsn(port):
    return f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo connect_timeout=2"


# --- minimal repl-admin client (for election timestamping)-----------
import hashlib
import hmac as _hmac
import socket
import struct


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
    # Replication protocol v2: mutual handshake proofs bound to both
    # nonces/node ids/terms, then per-frame HMAC + sequence numbers.
    import secrets as _secrets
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


def role_of(text):
    role = "?"
    for line in text.splitlines():
        if line.startswith("role"):
            role = line.split(":", 1)[-1].strip().split("=")[-1].strip()
    return role


def raft_state_of(text):
    for line in text.splitlines():
        if "raft_state" in line:
            return line.split(":", 1)[-1].strip().split("=")[-1].strip()
    return "?"


def wait_tcp(port, proc, timeout=30.0):
    import socket
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"proc exited rc={proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} never came up")


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    sec = ROOT / "secret.txt"
    sec.write_bytes(SECRET)
    procs = {}
    stop = threading.Event()
    try:
        for nid in (1, 2, 3):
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
            p = subprocess.Popen(args, stdout=log, stderr=log)
            procs[nid] = p
            wait_tcp(PG[nid], p)
            print(f"started node {nid} pid={p.pid}")
        gw_log = open(ROOT / "gateway.log", "ab")
        gw_args = [
            EXE_G,
            "--listen", f"127.0.0.1:{GW}",
            "--auth", "trust",
            "--backend-auth", "trust",
            "--backend-user", "esuyo",
            "--cluster-secret-file", str(sec),
            "--log-routing",
        ]
        for nid in (1, 2, 3):
            gw_args += ["--node", f"127.0.0.1:{PG[nid]}@127.0.0.1:{RAFT[nid]}"]
        gw = subprocess.Popen(gw_args, stdout=gw_log, stderr=gw_log)
        procs["gw"] = gw
        wait_tcp(GW, gw)
        print(f"started gateway pid={gw.pid}")

        # Find leader directly (CREATE TABLE succeeds only there).
        leader = None
        t_end = time.time() + 30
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
            print("FAIL: no leader found")
            return 1
        print(f"leader = node {leader}")

        # Seed through gateway.
        with psycopg.connect(dsn(GW), autocommit=True) as c:
            c.execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 1)")

        acks, errs = [], []
        elect_at = [None]
        t_kill = [None]

        def gw_probe():
            c = psycopg.connect(dsn(GW), autocommit=True)
            while not stop.is_set():
                try:
                    c.execute("INSERT INTO trades VALUES ('2026-12-11 10:00:01', 2)")
                    acks.append(time.time())
                except Exception as e:
                    errs.append((time.time(), str(e)[:90].replace("\n", " ")))
                    try:
                        c.close()
                    except Exception:
                        pass
                    try:
                        c = psycopg.connect(dsn(GW), autocommit=True)
                    except Exception:
                        time.sleep(0.1)
                time.sleep(0.02)
            c.close()

        def elect_probe():
            # Direct single-row inserts round-robin; first success
            # after the kill timestamps the election.
            conns = {}
            rr = 0
            while not stop.is_set():
                if t_kill[0] is None:
                    time.sleep(0.05)
                    continue
                rr = (rr + 1) % 3
                nid = rr + 1
                if nid == leader:
                    continue
                try:
                    c = conns.get(nid)
                    if c is None:
                        c = psycopg.connect(dsn(PG[nid]), autocommit=True)
                        conns[nid] = c
                    c.execute("INSERT INTO trades VALUES ('2026-12-11 10:00:02', 3)")
                    if elect_at[0] is None:
                        elect_at[0] = (nid, time.time())
                    return
                except Exception:
                    conns.pop(nid, None)
                    time.sleep(0.05)

        transitions = []

        def admin_probe():
            last = {}
            while not stop.is_set():
                if t_kill[0] is not None:
                    for nid in (2, 3):
                        try:
                            text = admin_status(RAFT[nid], SECRET)
                            r = f"{role_of(text)}/{raft_state_of(text)}"
                        except Exception:
                            r = "down"
                        if last.get(nid) != r:
                            transitions.append((time.time(), nid, r))
                            last[nid] = r
                time.sleep(0.15)

        tp = threading.Thread(target=gw_probe, daemon=True)
        te = threading.Thread(target=elect_probe, daemon=True)
        ta = threading.Thread(target=admin_probe, daemon=True)
        tp.start()
        te.start()
        ta.start()
        time.sleep(2.0)
        t_kill[0] = time.time()
        print(f"SIGKILL leader node {leader} pid={procs[leader].pid}")
        procs[leader].kill()
        time.sleep(14)
        stop.set()
        tp.join(timeout=3)
        te.join(timeout=3)
        ta.join(timeout=3)
        for t, nid, r in transitions:
            print(f"  admin-status node{nid} -> {r} at kill+{t - t_kill[0]:.3f}s")

        tk = t_kill[0]
        before = [t for t in acks if t < tk]
        after = [t for t in acks if t >= tk]
        last_before = before[-1] if before else None
        first_after = after[0] if after else None
        print(f"kill at {tk:.3f}")
        if elect_at[0]:
            print(f"elected: node {elect_at[0][0]} at +{elect_at[0][1] - tk:.3f}s")
        else:
            print("elected: NEVER (14s window)")
        if last_before and first_after:
            print(f"unavailability (last-ack -> first-ack): {first_after - last_before:.3f}s")
            print(f"kill -> first-ack: {first_after - tk:.3f}s")
        else:
            print("unavailability: never recovered in window")
        print(f"probe errors during window: {len([1 for t, _ in errs if t >= tk])}")
        kinds = {}
        for t, m in errs:
            if t >= tk:
                key = m[:40]
                kinds[key] = kinds.get(key, 0) + 1
        for k, v in sorted(kinds.items(), key=lambda kv: -kv[1])[:5]:
            print(f"  x{v}: {k}")
        return 0
    finally:
        for p in procs.values():
            try:
                p.kill()
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(main())
