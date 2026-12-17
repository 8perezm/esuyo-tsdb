#!/usr/bin/env python3
"""Structure-aware wire fuzzer / security probe for esuyo-tsdb.

Pure-stdlib raw-socket harness. Speaks enough PostgreSQL wire protocol
(startup, SSL/GSS/Cancel requests, SCRAM-SHA-256, MD5, cleartext, trust,
simple + extended protocol, COPY sub-protocol framing), the replication
Challenge/Hello handshake + secure frames, the gateway listener, and the
HTTP metrics endpoint. No product source is changed; this is a test tool.

Every phase ends with a liveness check (fresh connection + SELECT 1)
where a PG listener is in scope, plus optional /proc/<pid> RSS/fd sampling
on Linux. Results are appended as JSON lines to --out.
"""

import argparse
import base64
import hashlib
import hmac as hmac_mod
import json
import os
import random
import socket
import struct
import sys
import time

RESULTS = []
CTX = {}


def record(phase, case, ok, detail=""):
    rec = {"t": round(time.time(), 3), "phase": phase, "case": case,
           "ok": bool(ok), "detail": str(detail)[:600]}
    RESULTS.append(rec)
    print(f"[{phase}] {case}: {'OK ' if ok else 'FAIL'} {rec['detail'][:200]}", flush=True)
    if CTX.get("out"):
        with open(CTX["out"], "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
    return rec


# --------------------------------------------------------------------------
# small helpers
# --------------------------------------------------------------------------

def cstr(s):
    if isinstance(s, str):
        s = s.encode()
    return s + b"\x00"


def frame(tag, payload=b""):
    if isinstance(tag, str):
        tag = tag.encode()
    return tag + struct.pack(">i", len(payload) + 4) + payload


def startup_packet(params, code=196608):
    body = struct.pack(">i", code)
    for k, v in params.items():
        body += cstr(k) + cstr(v)
    body += b"\x00"
    return struct.pack(">i", len(body) + 4) + body


def untagged(code, extra=b""):
    body = struct.pack(">i", code) + extra
    return struct.pack(">i", len(body) + 4) + body


def recv_exact(sock, n, timeout=5.0):
    sock.settimeout(timeout)
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError(f"eof after {len(buf)}/{n} bytes")
        buf += chunk
    return buf


class PgConn:
    """Minimal PG frontend connection with a backend-message reader."""

    def __init__(self, host, port, timeout=5.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.backend_pid = None
        self.backend_secret = None
        self.buf = b""

    def send(self, data):
        self.sock.sendall(data)

    def read_msg(self, timeout=5.0):
        """Return (tag, payload) or None on clean EOF at a boundary."""
        self.sock.settimeout(timeout)
        hdr = b""
        while len(hdr) < 5:
            chunk = self.sock.recv(5 - len(hdr))
            if not chunk:
                if hdr:
                    raise ConnectionError("eof mid-header")
                return None
            hdr += chunk
        tag = hdr[0:1].decode("latin1")
        (length,) = struct.unpack(">i", hdr[1:5])
        if length < 4 or length > 256 * 1024 * 1024:
            raise ConnectionError(f"implausible backend length {length}")
        body = recv_exact(self.sock, length - 4, timeout) if length > 4 else b""
        if tag == "K" and len(body) >= 8:
            self.backend_pid, self.backend_secret = struct.unpack(">ii", body[:8])
        return tag, body

    def read_until_ready(self, timeout=5.0):
        """Collect messages until 'Z' (or EOF/error). Returns list."""
        out = []
        deadline = time.time() + timeout
        while True:
            left = deadline - time.time()
            if left <= 0:
                out.append(("TIMEOUT", b""))
                break
            try:
                m = self.read_msg(left)
            except (socket.timeout, TimeoutError):
                out.append(("TIMEOUT", b""))
                break
            except (ConnectionError, OSError) as e:
                out.append(("EOF", str(e).encode()))
                break
            if m is None:
                out.append(("EOF", b""))
                break
            out.append(m)
            if m[0] == "Z":
                break
        return out

    def try_read_some(self, timeout=1.0):
        try:
            self.sock.settimeout(timeout)
            return self.sock.recv(65536)
        except (socket.timeout, TimeoutError):
            return b"<timeout-open>"
        except OSError as e:
            return f"<error {e}>".encode()

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def parse_error(payload):
    fields = {}
    for part in payload.split(b"\x00"):
        if len(part) >= 2:
            fields[chr(part[0])] = part[1:].decode("utf-8", "replace")
    return fields


def err_summary(msgs):
    parts = []
    for tag, body in msgs:
        if tag == "E":
            f = parse_error(body)
            parts.append(f"S={f.get('S')} C={f.get('C')} M={f.get('M')}")
        elif tag in ("R", "Z", "EOF", "TIMEOUT"):
            parts.append(f"{tag}:{body[:40]!r}")
    return "; ".join(parts)


def pg_connect(host, port, user="esuyo", db="postgres", timeout=5.0):
    c = PgConn(host, port, timeout)
    c.send(startup_packet({"user": user, "database": db}))
    return c


def health_check(host, port, label, timeout=5.0):
    """Fresh trust-mode connection + SELECT 1. Returns (ok, detail)."""
    try:
        c = pg_connect(host, port, timeout=timeout)
        c.send(frame("Q", cstr("SELECT 1")))
        msgs = c.read_until_ready(timeout)
        c.close()
        s = err_summary(msgs)
        if any(t == "E" for t, _ in msgs) or msgs[-1][0] != "Z":
            return False, f"health {label}: {s}"
        return True, "SELECT 1 ok"
    except Exception as e:  # noqa: BLE001 - probe must never crash the harness
        return False, f"health {label} exception: {e}"


def proc_sample(pid):
    if not pid:
        return {}
    out = {}
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith(("VmRSS:", "VmSize:", "Threads:")):
                    k, v = line.split(":", 1)
                    out[k] = v.strip()
        out["fds"] = len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        pass
    return out


def connect_raw(host, port, timeout=5.0):
    s = socket.create_connection((host, port), timeout=timeout)
    s.settimeout(timeout)
    return s


# --------------------------------------------------------------------------
# SCRAM-SHA-256 client (RFC 5802, no channel binding: gs2 'n,,')
# --------------------------------------------------------------------------

def scram_round1():
    nonce = base64.b64encode(os.urandom(18)).decode()
    client_first_bare = f"n=esuyo,r={nonce}"
    initial = f"n,,{client_first_bare}".encode()
    return nonce, client_first_bare, initial


def scram_final(password, client_first_bare, server_first, client_nonce):
    parts = {}
    for piece in server_first.decode().split(","):
        k, _, v = piece.partition("=")
        parts[k] = v
    salt = base64.b64decode(parts["r"].rsplit(client_nonce, 1)[0] + client_nonce
                            if parts.get("r", "").endswith(client_nonce) else parts["r"])
    # server nonce = client nonce + server suffix; salt is separate field 's'
    salt = base64.b64decode(parts["s"])
    iterations = int(parts["i"])
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations, 32)
    client_key = hmac_mod.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    channel_binding = base64.b64encode(b"n,,").decode()
    final_bare = f"c={channel_binding},r={parts['r']}"
    auth_message = f"{client_first_bare},{server_first.decode()},{final_bare}".encode()
    signature = hmac_mod.new(stored_key, auth_message, hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(client_key, signature))
    final = f"{final_bare},p={base64.b64encode(proof).decode()}".encode()
    server_key = hmac_mod.new(salted, b"Server Key", hashlib.sha256).digest()
    return final, hmac_mod.new(server_key, auth_message, hashlib.sha256).digest()


def auth_attempt(host, port, user, password, mode, timeout=6.0):
    """One raw auth attempt. Returns (elapsed, messages-summary, authed)."""
    start = time.time()
    c = PgConn(host, port, timeout)
    c.send(startup_packet({"user": user, "database": "postgres"}))
    msgs = c.read_until_ready(timeout=min(timeout, 6.0)) if mode == "trust" else None
    if mode == "trust":
        el = time.time() - start
        authed = _is_authed(msgs)
        c.close()
        return el, err_summary(msgs), authed
    # read first backend message(s) looking for Authentication request
    first = c.read_msg(timeout)
    if first is None:
        c.close()
        return time.time() - start, "EOF-before-auth", False
    tag, body = first
    if tag == "E":
        c.close()
        return time.time() - start, err_summary([first]), False
    if tag != "R" or len(body) < 4:
        c.close()
        return time.time() - start, f"unexpected {tag} {body[:30]!r}", False
    (atype,) = struct.unpack(">i", body[:4])
    if mode == "cleartext" and atype == 3:
        c.send(frame("p", cstr(password)))
        msgs = c.read_until_ready(timeout)
    elif mode == "md5" and atype == 5:
        salt = body[4:8]
        stage1 = hashlib.md5((password + user).encode()).hexdigest()
        resp = "md5" + hashlib.md5(stage1.encode() + salt).hexdigest()
        c.send(frame("p", cstr(resp)))
        msgs = c.read_until_ready(timeout)
    elif mode == "scram" and atype == 10:
        nonce, bare, initial = scram_round1()
        payload = cstr("SCRAM-SHA-256") + struct.pack(">i", len(initial)) + initial
        c.send(frame("p", payload))
        cont = c.read_msg(timeout)
        if cont is None or cont[0] != "R":
            s = err_summary([cont]) if cont else "EOF"
            c.close()
            return time.time() - start, f"scram-server-first: {s}", False
        (atype2,) = struct.unpack(">i", cont[1][:4])
        if atype2 != 11:
            c.close()
            return time.time() - start, f"scram expected continue got R{atype2}", False
        final, _server_sig = scram_final(password, bare, cont[1][4:], nonce)
        c.send(frame("p", final))
        msgs = c.read_until_ready(timeout)
    else:
        c.close()
        return time.time() - start, f"mode {mode} vs auth type {atype}", False
    el = time.time() - start
    authed = _is_authed(msgs)
    c.close()
    return el, err_summary(msgs), authed


def _is_authed(msgs):
    """Authenticated iff AuthenticationOk (R/0) seen and no ErrorResponse.
    (The server sends ReadyForQuery even after a FATAL auth error.)"""
    ok = False
    for tag, body in msgs:
        if tag == "E":
            return False
        if tag == "R" and len(body) >= 4 and struct.unpack(">i", body[:4])[0] == 0:
            ok = True
    return ok


# --------------------------------------------------------------------------
# Phase: startup-packet fuzz (pre-auth, possibly unauthenticated surface)
# --------------------------------------------------------------------------

def phase_startup(host, port, health_port=None):
    hp = health_port or port

    def alive(label):
        ok, d = health_check(host, hp, label)
        record("startup", f"alive-after-{label}", ok, d)

    def case(name, blobs, expect_close=True, wait=1.0):
        try:
            s = connect_raw(host, port)
            for b in blobs:
                s.sendall(b)
            got = s.recv(4096) if wait else b""
            s.close()
            detail = f"recv={got[:80]!r}"
            record("startup", name, True, f"no crash; {detail}")
        except Exception as e:  # noqa: BLE001
            record("startup", name, True, f"connection error (expected class): {e}")
        alive(name)

    # SSL / GSS negotiation then garbage
    s = connect_raw(host, port)
    s.sendall(untagged(80877103))
    r1 = s.recv(1)
    record("startup", "sslrequest-refused-N", r1 == b"N", f"got {r1!r}")
    s.sendall(untagged(80877104))
    r2 = s.recv(1)
    record("startup", "gssencrequest-refused-N", r2 == b"N", f"got {r2!r}")
    s.sendall(startup_packet({"user": "esuyo"}))
    msgs = PgConn.__new__(PgConn)
    s.close()
    alive("ssl-gss-then-startup")

    # CancelRequest with bogus secret, then server must still serve
    body = struct.pack(">iii", 80877102, 424242, 1)
    pkt = struct.pack(">i", len(body) + 4) + body
    try:
        s = connect_raw(host, port)
        s.sendall(pkt)
        s.settimeout(1.5)
        try:
            got = s.recv(1024)
        except socket.timeout:
            got = b"<timeout>"
        s.close()
        record("startup", "cancel-bogus-secret", True, f"recv={got[:60]!r}")
    except Exception as e:  # noqa: BLE001
        record("startup", "cancel-bogus-secret", True, f"err {e}")
    alive("cancel-bogus")

    # CancelRequest truncated (len says 16, send 8)
    case("cancel-truncated", [struct.pack(">i", 16) + struct.pack(">i", 80877102)])
    # absurd startup lengths
    for name, ln in [("len-neg1", -1), ("len-zero", 0), ("len-3", 3),
                     ("len-4-only", 4), ("len-1gb-short-body", 1 << 30),
                     ("len-10001-over-small-limit-partial", 10001),
                     ("len-intmin", -2147483648)]:
        case(f"startup-{name}", [struct.pack(">i", ln) + b"\x00\x03\x00\x00abcd"])
    # unknown protocol code
    case("startup-unknown-code", [untagged(123456, b"user\x00esuyo\x00\x00")])
    # startup without NUL terminator on params
    body = struct.pack(">i", 196608) + b"user\x00esuyo"
    case("startup-no-final-nul", [struct.pack(">i", len(body) + 4) + body])
    # invalid UTF-8 in user name
    case("startup-invalid-utf8-user", [startup_packet({"user": b"\xff\xfe\xfd"})])
    # invalid UTF-8 in a startup parameter value
    case("startup-invalid-utf8-param",
         [startup_packet({"user": "esuyo", "options": b"\xff\xff"})])
    # NUL-heavy / empty user
    case("startup-empty-user", [startup_packet({"user": ""})])
    # byte-at-a-time trickle of a valid startup, then close without completing auth
    try:
        s = connect_raw(host, port)
        pkt = startup_packet({"user": "esuyo"})
        for i in range(min(10, len(pkt))):
            s.sendall(pkt[i:i + 1])
            time.sleep(0.02)
        s.close()
        record("startup", "startup-trickle-then-close", True, "sent 10 slow bytes")
    except Exception as e:  # noqa: BLE001
        record("startup", "startup-trickle-then-close", True, f"err {e}")
    alive("trickle")
    # plain garbage bytes (not a plausible length at all)
    case("garbage-100b", [os.urandom(100)])
    case("garbage-4096b", [os.urandom(4096)])
    # huge declared startup exactly at/above small limit with slow body dribble
    try:
        s = connect_raw(host, port)
        s.sendall(struct.pack(">i", 10001) + struct.pack(">i", 196608) + b"user\x00esuyo\x00")
        time.sleep(0.3)
        s.sendall(b"x" * 64)
        s.settimeout(2)
        try:
            got = s.recv(4096)
        except socket.timeout:
            got = b"<timeout-open>"
        s.close()
        record("startup", "startup-10001-dribble", True, f"recv={got[:80]!r}")
    except Exception as e:  # noqa: BLE001
        record("startup", "startup-10001-dribble", True, f"err {e}")
    alive("dribble-10001")


# --------------------------------------------------------------------------
# Phase: post-auth protocol state-machine violations (trust listener)
# --------------------------------------------------------------------------

def q(sql):
    return frame("Q", cstr(sql))


def parse_msg(name, sql, oids=()):
    p = cstr(name) + cstr(sql) + struct.pack(">h", len(oids))
    for o in oids:
        p += struct.pack(">i", o)
    return frame("P", p)


def bind_msg(portal, stmt, params=(), fmt_codes=(), result_fmts=()):
    p = cstr(portal) + cstr(stmt)
    p += struct.pack(">h", len(fmt_codes))
    for f in fmt_codes:
        p += struct.pack(">h", f)
    p += struct.pack(">h", len(params))
    for prm in params:
        if prm is None:
            p += struct.pack(">i", -1)
        else:
            p += struct.pack(">i", len(prm)) + prm
    p += struct.pack(">h", len(result_fmts))
    for f in result_fmts:
        p += struct.pack(">h", f)
    return frame("B", p)


def desc_msg(kind, name):
    return frame("D", kind.encode() + cstr(name))


def exec_msg(portal, maxrows=0):
    return frame("E", cstr(portal) + struct.pack(">i", maxrows))


def close_msg(kind, name):
    return frame("C", kind.encode() + cstr(name))


SYNC = frame("S")
FLUSH = frame("H")
TERM = frame("X")


def run_on_fresh(host, port, blobs, read_timeout=2.0):
    """Send blobs on a fresh trust connection; collect replies until Z/timeout."""
    c = pg_connect(host, port)
    msgs = list(c.read_until_ready(3))
    for b in blobs:
        c.send(b)
    msgs = c.read_until_ready(read_timeout)
    c.close()
    return msgs


def phase_protocol(host, port):
    def case(name, blobs, seed_sql=None):
        try:
            c = pg_connect(host, port)
            init = c.read_until_ready(3)
            if seed_sql:
                c.send(q(seed_sql))
                c.read_until_ready(5)
            for b in blobs:
                c.send(b)
            msgs = c.read_until_ready(3)
            c.close()
            ok_alive, d = health_check(host, port, name)
            s = err_summary(msgs)
            record("protocol", name, ok_alive,
                   f"alive={ok_alive} replies: {s[:300]}")
        except Exception as e:  # noqa: BLE001
            ok_alive, d = health_check(host, port, name)
            record("protocol", name, ok_alive, f"exception {e}; alive={ok_alive} {d}")

    case("bind-before-parse", [bind_msg("p1", "nope"), exec_msg("p1"), SYNC])
    case("execute-closed-portal", [exec_msg("ghost"), SYNC])
    case("describe-missing-stmt", [desc_msg("S", "ghost"), SYNC])
    case("describe-missing-portal", [desc_msg("P", "ghost"), SYNC])
    case("close-missing-then-sync", [close_msg("S", "ghost"), SYNC,
                                     q("SELECT 1")])
    case("parse-then-execute-wrong-name", [parse_msg("s1", "SELECT 1"),
                                           bind_msg("p1", "s2"), SYNC])
    case("sync-storm-1000", [SYNC] * 1000 + [q("SELECT 1")])
    case("flush-storm-1000", [FLUSH] * 1000 + [q("SELECT 1")])
    case("copydata-outside-copy", [frame("d", b"1\t2\t\n"), SYNC])
    case("copydone-outside-copy", [frame("c"), SYNC])
    case("copyfail-outside-copy", [frame("f", cstr("boom")), SYNC])
    case("query-invalid-utf8", [frame("Q", b"\xff\xfe SELECT \x80\x81\x00")])
    case("query-embedded-nul-extra", [frame("Q", b"SELECT 1\x00GARBAGE\x00")])
    case("query-no-nul-terminator", [frame("Q", b"SELECT 1")])
    case("query-empty", [frame("Q", b"\x00")])
    case("query-only-semicolons", [q(";;;")])
    case("unknown-tag-Z", [frame("Z", b"hello"), q("SELECT 1")])
    case("unknown-tag-9", [frame("9", b"\x00" * 20), q("SELECT 1")])
    case("execute-negative-maxrows",
         [parse_msg("s1", "SELECT 1"), bind_msg("p1", "s1"), exec_msg("p1", -5), SYNC])
    case("parse-huge-paramtype-count-truncated",
         [frame("P", cstr("s1") + cstr("SELECT $1") + struct.pack(">h", 32767)), SYNC])
    case("bind-huge-paramcount-truncated",
         [parse_msg("s1", "SELECT $1"), frame("B", cstr("p1") + cstr("s1") +
          struct.pack(">h", 0) + struct.pack(">H", 60000)), SYNC])
    case("bind-param-len-neg5",
         [parse_msg("s1", "SELECT $1"),
          frame("B", cstr("p1") + cstr("s1") + struct.pack(">h", 0) +
                struct.pack(">h", 1) + struct.pack(">i", -5)), SYNC])
    case("bind-param-len-huge-declared-short-body",
         [parse_msg("s1", "SELECT $1"),
          frame("B", cstr("p1") + cstr("s1") + struct.pack(">h", 0) +
                struct.pack(">h", 1) + struct.pack(">i", 1 << 30) + b"short"), SYNC])
    case("bind-invalid-utf8-names",
         [frame("B", b"\xff\x00\xfe\x00" + struct.pack(">h", 0) +
                struct.pack(">h", 0) + struct.pack(">h", 0)), SYNC])
    case("frame-len-negative-postauth",
         [b"Q" + struct.pack(">i", -1) + b"SELECT 1\x00"])
    case("frame-len-3-postauth", [b"Q" + struct.pack(">i", 3)])
    case("frame-len-2gb-short-body", [b"Q" + struct.pack(">i", 2_000_000_000) + b"SELECT 1\x00"])
    case("frame-len-17mb-over-default-maxmsg",
         [b"Q" + struct.pack(">i", 17 * 1024 * 1024 + 4)])
    # 1000 prepared statements in one session
    try:
        c = pg_connect(host, port)
        c.read_until_ready(3)
        blob = b""
        for i in range(1000):
            blob += parse_msg(f"s{i}", "SELECT 1")
        blob += SYNC
        c.send(blob)
        msgs = c.read_until_ready(10)
        n_parse_complete = sum(1 for t, _ in msgs if t == "1")
        c.close()
        ok_alive, _ = health_check(host, port, "1000-parses")
        record("protocol", "parse-1000-statements-one-session", ok_alive,
               f"ParseComplete={n_parse_complete} alive={ok_alive} {err_summary(msgs)[:160]}")
    except Exception as e:  # noqa: BLE001
        record("protocol", "parse-1000-statements-one-session", False, f"exc {e}")
    # pipelined 10k simple queries
    try:
        c = pg_connect(host, port)
        c.read_until_ready(3)
        t0 = time.time()
        c.send(q("SELECT 1") * 10000)
        msgs = c.read_until_ready(20)
        dt = time.time() - t0
        zcount = sum(1 for t, _ in msgs if t == "Z")
        c.close()
        ok_alive, _ = health_check(host, port, "10k-pipeline")
        record("protocol", "pipelined-10000-queries", ok_alive,
               f"ReadyForQuery={zcount} in {dt:.1f}s alive={ok_alive}")
    except Exception as e:  # noqa: BLE001
        record("protocol", "pipelined-10000-queries", False, f"exc {e}")
    # terminate inside pipeline then more bytes
    case("terminate-then-query-same-send", [TERM + q("SELECT 1")])
    # COPY in via extended protocol then stray CopyData after CopyDone
    case("copy-flow-then-stray-copydata",
         [q("CREATE TABLE IF NOT EXISTS wf_copy (ts TIMESTAMP, sym SYMBOL, v LONG)"),
          frame("Q", cstr("COPY wf_copy FROM STDIN"))], seed_sql=None)


def phase_mutation(host, port, iterations=250, seed=20261216):
    rng = random.Random(seed)
    valid = [
        startup_packet({"user": "esuyo", "database": "postgres"}),
        q("SELECT 1"),
        parse_msg("s1", "SELECT $1::bigint"),
        bind_msg("p1", "s1", params=[b"42"]),
        exec_msg("p1"),
        desc_msg("S", "s1"),
        SYNC,
        frame("d", b"2024-01-01 00:00:00\tABC\t1\n"),
    ]
    bad = 0
    for i in range(iterations):
        seq = [rng.choice(valid) for _ in range(rng.randint(1, 6))]
        blob = b"".join(seq)
        # byte-level mutations: flip / truncate / insert NULs
        blob = bytearray(blob)
        for _ in range(rng.randint(1, 8)):
            if not blob:
                break
            pos = rng.randrange(len(blob))
            op = rng.random()
            if op < 0.5:
                blob[pos] ^= 1 << rng.randrange(8)
            elif op < 0.7:
                blob[pos] = 0
            elif op < 0.85:
                blob[pos] = rng.randrange(256)
            else:
                del blob[pos]
        if rng.random() < 0.25 and blob:
            blob = blob[:rng.randrange(len(blob))]
        try:
            s = connect_raw(host, port, timeout=3)
            s.sendall(bytes(blob))
            s.settimeout(0.6)
            try:
                s.recv(8192)
            except (socket.timeout, TimeoutError, ConnectionError, OSError):
                pass
            s.close()
        except (ConnectionError, OSError):
            pass
        if i % 25 == 0 or i == iterations - 1:
            ok, d = health_check(host, port, f"mut{i}")
            if not ok:
                bad += 1
                record("mutation", f"iter-{i}-alive", False, d)
                break
    ok, d = health_check(host, port, "mutation-final")
    record("mutation", f"byte-mutations-{iterations}-iters", ok and bad == 0,
           f"seed={seed} final-health: {d}")


# --------------------------------------------------------------------------
# Phase: floods / slowloris / fd behaviour
# --------------------------------------------------------------------------

def phase_flood(host, port, max_conns_hint=20, hold=3.0, pid=None):
    before = proc_sample(pid)
    socks = []
    rejected = 0
    try:
        for _ in range(max_conns_hint + 30):
            try:
                s = connect_raw(host, port, timeout=3)
                s.sendall(startup_packet({"user": "esuyo"}))
                socks.append(s)
            except OSError:
                rejected += 1
        time.sleep(hold)
        mid = proc_sample(pid)
        # try a fresh health connect while flooded (may be rejected 53300)
        ok_flooded, d_flooded = health_check(host, port, "during-flood", timeout=3)
        for s in socks:
            try:
                s.close()
            except OSError:
                pass
        socks = []
        time.sleep(1.0)
        ok_after, d_after = health_check(host, port, "after-flood")
        after = proc_sample(pid)
        record("flood", "connection-flood-maxplus30", ok_after,
               f"opened={len(socks) if socks else 'n/a'} health_during={ok_flooded}({d_flooded[:80]}) "
               f"after={d_after} rss_before={before} rss_mid={mid} rss_after={after}")
    except Exception as e:  # noqa: BLE001
        record("flood", "connection-flood-maxplus30", False, f"exc {e}")
        for s in socks:
            try:
                s.close()
            except OSError:
                pass


def phase_slowloris(host, port, pid=None, wait_secs=8):
    socks = []
    try:
        pkt = startup_packet({"user": "esuyo"})
        for _ in range(8):
            s = connect_raw(host, port, timeout=3)
            s.sendall(pkt[:3])  # partial startup, then stall
            socks.append(s)
        ok_mid, d_mid = health_check(host, port, "slowloris-mid", timeout=3)
        sample = proc_sample(pid)
        time.sleep(wait_secs)
        ok_after, d_after = health_check(host, port, "slowloris-after")
        for s in socks:
            s.close()
        record("slowloris", "preauth-slowloris-8-conns", ok_mid and ok_after,
               f"mid={d_mid} after={d_after} proc={sample}")
    except Exception as e:  # noqa: BLE001
        record("slowloris", "preauth-slowloris-8-conns", False, f"exc {e}")
        for s in socks:
            try:
                s.close()
            except OSError:
                pass
    # post-auth idle hold: with default --idle-timeout-secs 0 the slot is
    # held indefinitely; measure only that it stays open past a few seconds
    # (full timeout behaviour is configuration, see report).
    try:
        c = pg_connect(host, port)
        c.read_until_ready(3)
        time.sleep(3)
        c.send(q("SELECT 1"))
        msgs = c.read_until_ready(3)
        c.close()
        still = any(t == "Z" for t, _ in msgs)
        record("slowloris", "postauth-idle-hold-3s", True,
               f"connection usable after 3s idle: {still} (default idle-timeout=0 disables expiry)")
    except Exception as e:  # noqa: BLE001
        record("slowloris", "postauth-idle-hold-3s", False, f"exc {e}")


# --------------------------------------------------------------------------
# Phase: statement-timeout latency probe (cooperative deadline checks?)
# --------------------------------------------------------------------------

def phase_timeout_probe(host, port):
    probes = [
        ("cross-100k-x-100k", "SELECT count(*) FROM generate_series(1, 100000) a, generate_series(1, 100000) b"),
        ("cross-1000-cubed", "SELECT count(*) FROM generate_series(1, 1000) a, generate_series(1, 1000) b, generate_series(1, 1000) c"),
        ("recursive-cte-1e9", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 1000000000) SELECT count(*) FROM r"),
        ("series-sum-2e9", "SELECT sum(g) FROM generate_series(1, 2000000000) g"),
    ]
    for name, sql in probes:
        t0 = time.time()
        c = None
        try:
            c = pg_connect(host, port, timeout=75)
            c.read_until_ready(5)
            pid, secret = c.backend_pid, c.backend_secret
            c.send(q(sql))
            msgs = c.read_until_ready(70)
            dt = time.time() - t0
            s = err_summary(msgs)
            timed_out = msgs and msgs[-1][0] == "TIMEOUT"
            if timed_out:
                # try cancel, then give 10 more seconds
                try:
                    cs = connect_raw(host, port, timeout=3)
                    body = struct.pack(">iii", 80877102, pid or 0, secret or 0)
                    cs.sendall(struct.pack(">i", len(body) + 4) + body)
                    cs.close()
                except OSError:
                    pass
                msgs2 = c.read_until_ready(10)
                dt = time.time() - t0
                s += " | after-cancel: " + err_summary(msgs2)
            c.close()
            is57014 = "57014" in s
            record("timeout-probe", name, True,
                   f"stopped_after={dt:.2f}s deadline_57014={is57014} detail={s[:240]}")
        except Exception as e:  # noqa: BLE001
            dt = time.time() - t0
            record("timeout-probe", name, True, f"exc after {dt:.1f}s: {e}")
            if c is not None:
                c.close()
        ok, d = health_check(host, port, f"timeout-probe-{name}")
        record("timeout-probe", f"alive-after-{name}", ok, d)


# --------------------------------------------------------------------------
# Phase: authentication probes (timing / error-text / brute-force rate)
# --------------------------------------------------------------------------

def phase_auth(hosts):
    """hosts: dict mode -> (host, port, correct_password)"""
    pw = "WireFuzzPW!42"
    for mode, (host, port) in hosts.items():
        # correct password control
        try:
            el, s, authed = auth_attempt(host, port, "esuyo", pw, mode)
            record("auth", f"{mode}-correct-password", authed, f"{el:.3f}s {s[:160]}")
        except Exception as e:  # noqa: BLE001
            record("auth", f"{mode}-correct-password", False, f"exc {e}")
        # wrong password, correct user
        try:
            elw, sw, aw = auth_attempt(host, port, "esuyo", "wrong-password", mode)
            record("auth", f"{mode}-wrong-password-rejected", not aw, f"{elw:.3f}s {sw[:200]}")
        except Exception as e:  # noqa: BLE001
            record("auth", f"{mode}-wrong-password-rejected", True, f"exc {e}")
            elw, sw = -1, ""
        # unknown user, (the correct) password
        try:
            elu, su, au = auth_attempt(host, port, "no_such_user_xyz", pw, mode)
            record("auth", f"{mode}-unknown-user-rejected", not au, f"{elu:.3f}s {su[:200]}")
            # PostgreSQL echoes the presented username in both cases; compare
            # the message shape with the username normalised away.
            import re as _re
            def norm(s, user):
                m = _re.search(r"S=(\S+) C=(\S+) M=([^;]*)", s)
                core = f"{m.group(1)} {m.group(2)} {m.group(3)}" if m else s
                return core.replace(f'"{user}"', '"USER"').replace(user, "USER")
            same_text = norm(sw, "esuyo") == norm(su, "no_such_user_xyz")
            record("auth", f"{mode}-error-text-identical-unknown-vs-wrong", same_text,
                   f"wrong={sw[:140]!r} unknown={su[:140]!r} (username-normalised "
                   f"identical={same_text}; note SCRAM unknown-user fails before "
                   f"the salt challenge, visible in the summary stage)")
            ratio = (elu / elw) if elw and elw > 0 else -1
            record("auth", f"{mode}-timing-unknown-vs-wrong", True,
                   f"wrong={elw:.3f}s unknown={elu:.3f}s ratio={ratio:.2f}")
        except Exception as e:  # noqa: BLE001
            record("auth", f"{mode}-unknown-user", True, f"exc {e}")
        # brute-force rate: 30 rapid wrong attempts, no lockout expected
        t0 = time.time()
        n_ok = 0
        n = 30
        for i in range(n):
            try:
                _, _, authed = auth_attempt(host, port, "esuyo", f"guess-{i}", mode, timeout=4)
                n_ok += 1 if authed else 0
            except Exception:  # noqa: BLE001
                pass
        dt = time.time() - t0
        record("auth", f"{mode}-bruteforce-30-attempts", n_ok == 0,
               f"{n} wrong attempts in {dt:.2f}s ({n/max(dt,0.01):.1f}/s), authed={n_ok}, no lockout observed")


# --------------------------------------------------------------------------
# Phase: replication forged peer
# --------------------------------------------------------------------------

REPL_LABEL_CLIENT_PROOF = b"esuyo-repl-v2/client-proof"
REPL_LABEL_SERVER_PROOF = b"esuyo-repl-v2/server-proof"
REPL_LABEL_C2S = b"esuyo-repl-v2/client-to-server-key"
REPL_LABEL_S2C = b"esuyo-repl-v2/server-to-client-key"
MSG_CHALLENGE, MSG_HELLO, MSG_WELCOME, MSG_ERROR_T = 1, 2, 3, 11


def repl_read_plain(sock, timeout=5.0):
    sock.settimeout(timeout)
    hdr = recv_exact(sock, 4, timeout)
    (length,) = struct.unpack("<I", hdr)
    if length == 0 or length > 64 * 1024:
        raise ConnectionError(f"bad plain frame len {length}")
    body = recv_exact(sock, length, timeout)
    return body[0], body[1:]


def repl_write_plain(sock, ty, payload):
    frame_body = bytes([ty]) + payload
    sock.sendall(struct.pack("<I", len(frame_body)) + frame_body)


def w_u32(v):
    return struct.pack("<I", v)


def w_u64(v):
    return struct.pack("<Q", v)


def w_str(s):
    b = s.encode() if isinstance(s, str) else s
    return struct.pack("<I", len(b)) + b


def w_bytes(b):
    return struct.pack("<I", len(b)) + b


class ReplReader:
    def __init__(self, buf):
        self.buf = buf
        self.pos = 0

    def take(self, n):
        out = self.buf[self.pos:self.pos + n]
        if len(out) < n:
            raise ValueError("truncated")
        self.pos += n
        return out

    def u32(self):
        return struct.unpack("<I", self.take(4))[0]

    def u64(self):
        return struct.pack("<Q", self.take(8)) and struct.unpack("<Q", self.take(8))[0] if False else self._u64()

    def _u64(self):
        return struct.unpack("<Q", self.take(8))[0]

    def string(self):
        n = self.u32()
        return self.take(n).decode("utf-8", "replace")


def repl_transcript(proto, nonce_s, nonce_c, term_s, term_c, node_s, node_c):
    return (w_u32(proto) + nonce_s + nonce_c + w_u64(term_s) + w_u64(term_c) +
            w_str(node_s) + w_str(node_c))


def repl_session_keys(secret, transcript):
    if secret:
        c2s = hmac_mod.new(secret, REPL_LABEL_C2S + transcript, hashlib.sha256).digest()
        s2c = hmac_mod.new(secret, REPL_LABEL_S2C + transcript, hashlib.sha256).digest()
    else:
        c2s = hashlib.sha256(REPL_LABEL_C2S + transcript).digest()
        s2c = hashlib.sha256(REPL_LABEL_S2C + transcript).digest()
    return c2s, s2c


def repl_secure_frame(key, seq, ty, payload):
    length = len(payload) + 8 + 1 + 32
    mac = hmac_mod.new(key, struct.pack("<Q", seq) + struct.pack("<I", length) +
                       bytes([ty]) + payload, hashlib.sha256).digest()
    return (struct.pack("<I", length) + struct.pack("<Q", seq) + bytes([ty]) +
            payload + mac)


def repl_read_secure(sock, key, expected_seq, timeout=5.0):
    hdr = recv_exact(sock, 4, timeout)
    (length,) = struct.unpack("<I", hdr)
    if length < 41 or length > 256 * 1024 * 1024:
        raise ConnectionError(f"bad secure len {length}")
    head = recv_exact(sock, 9, timeout)
    seq = struct.unpack("<Q", head[:8])[0]
    ty = head[8]
    rest = recv_exact(sock, length - 9, timeout)
    payload, mac = rest[:-32], rest[-32:]
    expect = hmac_mod.new(key, struct.pack("<Q", seq) + struct.pack("<I", length) +
                          bytes([ty]) + payload, hashlib.sha256).digest()
    if seq != expected_seq or not hmac_mod.compare_digest(expect, mac):
        raise ConnectionError(f"mac/seq mismatch seq={seq} exp={expected_seq}")
    return ty, payload


def repl_handshake(host, port, secret=None, proto=5, proof_override=None,
                   node_id="forged-peer", term_client=0):
    """Returns (sock, c2s_key, s2c_key, welcome_payload) or raises."""
    s = connect_raw(host, port, timeout=5)
    ty, payload = repl_read_plain(s)
    if ty != MSG_CHALLENGE:
        raise ConnectionError(f"expected challenge got type {ty}")
    r = ReplReader(payload)
    srv_proto = r.u32()
    nonce_s = r.take(32)
    term_s = r.u64()
    node_s = r.string()
    nonce_c = os.urandom(32)
    transcript = repl_transcript(proto, nonce_s, nonce_c, term_s, term_client,
                                 node_s, node_id)
    if proof_override is not None:
        proof = proof_override
    elif secret:
        proof = hmac_mod.new(secret, REPL_LABEL_CLIENT_PROOF + transcript,
                             hashlib.sha256).digest()
    else:
        proof = b"\x00" * 32
    hello = w_u32(proto) + nonce_c + w_u64(term_client) + w_str(node_id) + w_bytes(proof)
    repl_write_plain(s, MSG_HELLO, hello)
    ty2, payload2 = repl_read_plain(s)
    if ty2 == MSG_ERROR_T:
        r2 = ReplReader(payload2)
        try:
            msg = r2.string()
        except Exception:  # noqa: BLE001
            msg = repr(payload2[:120])
        s.close()
        raise PermissionError(f"handshake refused: {msg}")
    if ty2 != MSG_WELCOME:
        s.close()
        raise ConnectionError(f"expected welcome got {ty2}")
    c2s, s2c = repl_session_keys(secret, transcript)
    return s, c2s, s2c, payload2


def phase_repl(host, port, secret, label, pid=None, allow_subscribe=False):
    """Forged-peer probes against one repl listener. secret=None means the
    server is expected to run without a cluster secret (loopback)."""
    pfx = f"repl-{label}"

    def case(name, fn):
        try:
            fn()
        except PermissionError as e:
            record(pfx, name, True, f"refused: {e}")
        except Exception as e:  # noqa: BLE001
            record(pfx, name, True, f"conn ended: {type(e).__name__}: {e}")

    def garbage_first():
        s = connect_raw(host, port)
        s.sendall(os.urandom(64))
        s.close()
    case("garbage-before-anything", garbage_first)

    def huge_plain_len():
        s = connect_raw(host, port)
        ty, payload = repl_read_plain(s)
        s.sendall(struct.pack("<I", 0x7fffffff) + b"\x02hello")
        s.close()
    case("huge-handshake-length-header", huge_plain_len)

    def bad_proof():
        s, _, _, _ = repl_handshake(host, port, secret=secret,
                                    proof_override=b"\x00" * 32)
        s.close()
        raise ConnectionError("handshake SUCCEEDED with zero proof (noted)")
    if secret:
        case("zero-proof-hello", bad_proof)
    else:
        case("zero-proof-hello-nosecret-mode", bad_proof)

    def downgrade():
        s, _, _, _ = repl_handshake(host, port, secret=secret, proto=2)
        s.close()
        raise ConnectionError("downgrade SUCCEEDED (noted)")
    case("protocol-downgrade-v2", downgrade)

    def truncated_hello():
        s = connect_raw(host, port)
        ty, payload = repl_read_plain(s)
        repl_write_plain(s, MSG_HELLO, b"\x05\x00")
        s.close()
    case("truncated-hello", truncated_hello)

    def invalid_utf8_node():
        s = connect_raw(host, port)
        ty, payload = repl_read_plain(s)
        r = ReplReader(payload)
        srv_proto = r.u32()
        nonce_s = r.take(32)
        term_s = r.u64()
        node_s = r.string()
        nonce_c = os.urandom(32)
        hello = (w_u32(5) + nonce_c + w_u64(0) +
                 struct.pack("<I", 2) + b"\xff\xfe" + w_bytes(b"\x00" * 32))
        repl_write_plain(s, MSG_HELLO, hello)
        s.close()
    case("hello-invalid-utf8-nodeid", invalid_utf8_node)

    if allow_subscribe:
        # Full forged-peer session in no-secret mode: Subscribe + Admin status.
        try:
            s, c2s, s2c, _ = repl_handshake(host, port, secret=None)
            sub = w_u64(1) + w_u64(0) + b"\x00" + w_str("forged-peer")
            s.sendall(repl_secure_frame(c2s, 0, 4, sub))  # MSG_SUBSCRIBE=4
            s.settimeout(3)
            try:
                ty, payload = repl_read_secure(s, s2c, 0, timeout=3)
                record(pfx, "forged-subscribe-receives-frames", True,
                       f"got frame type={ty} len={len(payload)} (WAL entries/snapshot leaked to unauthenticated loopback peer)")
            except Exception as e:  # noqa: BLE001
                record(pfx, "forged-subscribe-receives-frames", True,
                       f"subscribed; no frame within timeout: {e}")
            s.close()
        except Exception as e:  # noqa: BLE001
            record(pfx, "forged-subscribe", False, f"exc {e}")
        try:
            s, c2s, s2c, _ = repl_handshake(host, port, secret=None)
            admin = w_str("status") + w_str("")
            s.sendall(repl_secure_frame(c2s, 0, 12, admin))  # MSG_ADMIN_REQUEST
            ty, payload = repl_read_secure(s, s2c, 0, timeout=3)
            r = ReplReader(payload)
            txt = r.string() if ty == 13 else repr(payload[:120])
            record(pfx, "forged-admin-status", True, f"admin reply type={ty}: {txt[:200]}")
            s.close()
        except Exception as e:  # noqa: BLE001
            record(pfx, "forged-admin-status", False, f"exc {e}")
        # declared 256 MiB secure frame, body withheld: allocation-before-MAC probe
        try:
            before = proc_sample(pid)
            s, c2s, s2c, _ = repl_handshake(host, port, secret=None)
            length = 256 * 1024 * 1024
            s.sendall(struct.pack("<I", length) + struct.pack("<Q", 0) + b"\x04")
            time.sleep(2.0)
            during = proc_sample(pid)
            s.close()
            time.sleep(0.5)
            after = proc_sample(pid)
            record(pfx, "secure-frame-256mib-declared-withheld-body", True,
                   f"before={before} during={during} after={after} "
                   "(server allocates payload buffer before MAC verification; see net.rs read_secure_frame)")
        except Exception as e:  # noqa: BLE001
            record(pfx, "secure-frame-256mib-declared-withheld-body", False, f"exc {e}")
        # replay: send same secure frame twice
        try:
            s, c2s, s2c, _ = repl_handshake(host, port, secret=None)
            admin = w_str("status") + w_str("")
            f0 = repl_secure_frame(c2s, 0, 12, admin)
            s.sendall(f0 + f0)
            s.settimeout(2)
            try:
                got = s.recv(4096)
            except (socket.timeout, TimeoutError):
                got = b"<timeout>"
            s.close()
            record(pfx, "secure-frame-replay-same-frame-twice", True,
                   f"recv={got[:60]!r} (second frame must be refused: seq/MAC)")
        except Exception as e:  # noqa: BLE001
            record(pfx, "secure-frame-replay-same-frame-twice", True, f"exc {e}")
    else:
        # with a secret: correct-proof control proves harness validity
        try:
            s, c2s, s2c, _ = repl_handshake(host, port, secret=secret)
            admin = w_str("status") + w_str("")
            s.sendall(repl_secure_frame(c2s, 0, 12, admin))
            ty, payload = repl_read_secure(s, s2c, 0, timeout=3)
            record(pfx, "correct-proof-control-admin-status", ty == 13,
                   f"frame type={ty} len={len(payload)}")
            s.close()
        except Exception as e:  # noqa: BLE001
            record(pfx, "correct-proof-control-admin-status", False, f"exc {e}")
        # wrong-key secure frame after a valid handshake
        try:
            s, c2s, s2c, _ = repl_handshake(host, port, secret=secret)
            bad = repl_secure_frame(b"\x07" * 32, 0, 12, w_str("status") + w_str(""))
            s.sendall(bad)
            s.settimeout(2)
            try:
                got = s.recv(4096)
            except (socket.timeout, TimeoutError):
                got = b"<timeout>"
            s.close()
            record(pfx, "wrong-mac-secure-frame", True, f"recv={got[:60]!r}")
        except Exception as e:  # noqa: BLE001
            record(pfx, "wrong-mac-secure-frame", True, f"exc {e}")


# --------------------------------------------------------------------------
# Phase: gateway forged client (startup/auth surface; backend may be up)
# --------------------------------------------------------------------------

def phase_gateway(host, port, health_host=None, health_port=None):
    # reuse startup fuzz against gateway; health via gateway if it proxies
    phase_startup(host, port, health_port=health_port or port)
    # unknown user vs wrong password at gateway (error text)
    try:
        elw, sw, aw = (0, "", False)
        # cleartext-style probe: gateway auth mode unknown here; use raw
        # startup + whatever auth request arrives, answer wrong password.
        for user, pw, label in [("esuyo", "wrong", "known-user-wrong-pw"),
                                ("ghost_user", "wrong", "unknown-user")]:
            c = PgConn(host, port, 5)
            c.send(startup_packet({"user": user, "database": "postgres"}))
            first = c.read_msg(5)
            summ = ""
            if first and first[0] == "R" and len(first[1]) >= 4:
                (atype,) = struct.unpack(">i", first[1][:4])
                if atype == 3:
                    c.send(frame("p", cstr(pw)))
                    msgs = c.read_until_ready(5)
                    summ = err_summary(msgs)
                elif atype == 10:
                    nonce, bare, initial = scram_round1()
                    payload = cstr("SCRAM-SHA-256") + struct.pack(">i", len(initial)) + initial
                    c.send(frame("p", payload))
                    cont = c.read_msg(5)
                    if cont and cont[0] == "R":
                        final, _ = scram_final(pw, bare, cont[1][4:], nonce)
                        c.send(frame("p", final))
                        msgs = c.read_until_ready(5)
                        summ = err_summary(msgs)
                    else:
                        summ = f"no-sasl-continue {cont}"
                else:
                    summ = f"auth-type-{atype}"
            elif first:
                summ = err_summary([first])
            record("gateway-auth", label, True, summ[:240])
            c.close()
    except Exception as e:  # noqa: BLE001
        record("gateway-auth", "user-enumeration-probe", True, f"exc {e}")
    # pre-auth oversized password frame (gateway AUTH_FRAME_BYTES = 64KiB):
    # connect, startup as correct user, then announce a 1 MiB 'p' frame.
    try:
        c = PgConn(host, port, 5)
        c.send(startup_packet({"user": "esuyo", "database": "postgres"}))
        first = c.read_msg(5)
        if first and first[0] == "R":
            (atype,) = struct.unpack(">i", first[1][:4])
            if atype in (3, 10):
                c.send(b"p" + struct.pack(">i", 1024 * 1024 + 4) + b"A" * 64)
                c.sock.settimeout(2)
                try:
                    got = c.sock.recv(4096)
                except (socket.timeout, TimeoutError):
                    got = b"<timeout-open>"
                record("gateway-auth", "preauth-oversized-password-frame", True,
                       f"recv={got[:100]!r}")
        else:
            record("gateway-auth", "preauth-oversized-password-frame", True,
                   f"no auth request: {first}")
        c.close()
    except Exception as e:  # noqa: BLE001
        record("gateway-auth", "preauth-oversized-password-frame", True, f"exc {e}")


# --------------------------------------------------------------------------
# Phase: HTTP metrics endpoint
# --------------------------------------------------------------------------

def http_case(host, port, name, blob, wait_reply=True):
    try:
        s = connect_raw(host, port, timeout=3)
        s.sendall(blob)
        if wait_reply:
            s.settimeout(3)
            try:
                got = s.recv(8192)
            except (socket.timeout, TimeoutError):
                got = b"<timeout>"
            except OSError as e:
                got = f"<err {e}>".encode()
        else:
            got = b"<not-read>"
        s.close()
        return got
    except Exception as e:  # noqa: BLE001
        return f"<exc {e}>".encode()


def phase_metrics(host, port):
    cases = [
        ("get-health", b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n"),
        ("get-ready", b"GET /ready HTTP/1.1\r\nHost: x\r\n\r\n"),
        ("get-metrics", b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"),
        ("head-metrics", b"HEAD /metrics HTTP/1.1\r\nHost: x\r\n\r\n"),
        ("post-metrics-405", b"POST /metrics HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n\r\nxxxx"),
        ("unknown-path-404", b"GET /etc/passwd HTTP/1.1\r\nHost: x\r\n\r\n"),
        ("query-string-metrics", b"GET /metrics?x=1 HTTP/1.1\r\nHost: x\r\n\r\n"),
        ("garbage-request", b"\x00\x01\x02garbage\r\n\r\n"),
        ("huge-header-16k", b"GET /metrics HTTP/1.1\r\nX-Pad: " + b"A" * 16000 + b"\r\n\r\n"),
        ("lowercase-get", b"get /metrics HTTP/1.1\r\n\r\n"),
        ("no-version", b"GET /metrics\r\n\r\n"),
        ("lf-only", b"GET /health HTTP/1.1\nHost: x\n\n"),
    ]
    for name, blob in cases:
        got = http_case(host, port, name, blob)
        first = got.split(b"\r\n", 1)[0][:80]
        record("metrics", name, True, f"reply: {first!r}")
    # secret scan on /metrics body
    got = http_case(host, port, "metrics-body", b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n")
    body = got.decode("utf-8", "replace")
    leaked = [w for w in ("password", "secret", "WireFuzzPW") if w.lower() in body.lower()]
    record("metrics", "metrics-body-secret-scan", not leaked,
           f"leaked-words={leaked} body-bytes={len(got)} sample={body[:160]!r}")
    # slow-head flood: 40 conns trickling headers, cap is 32 concurrent
    socks = []
    try:
        for _ in range(40):
            s = connect_raw(host, port, timeout=3)
            s.sendall(b"GET /metrics HTTP/1.1\r\n")
            socks.append(s)
        time.sleep(1.0)
        got = http_case(host, port, "after-slow-flood",
                        b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
        during = got.split(b"\r\n")[0][:60]
        for s in socks:
            s.close()
        time.sleep(1.0)
        got2 = http_case(host, port, "post-flood-health",
                         b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
        record("metrics", "slow-head-flood-40", b"200" in got2.split(b"\r\n")[0],
               f"health-during-flood={during!r} (32-permit cap drops excess) "
               f"health-after-release={got2.split(chr(13).encode())[0][:60]!r}")
    except Exception as e:  # noqa: BLE001
        record("metrics", "slow-head-flood-40", False, f"exc {e}")
        for s in socks:
            try:
                s.close()
            except OSError:
                pass


# --------------------------------------------------------------------------
# Phase: server-side COPY path traversal (trust PG with --copy-dir)
# --------------------------------------------------------------------------

def phase_copyfile(host, port, copy_root):
    def try_sql(name, sql):
        try:
            c = pg_connect(host, port)
            c.read_until_ready(3)
            c.send(q(sql))
            msgs = c.read_until_ready(6)
            s = err_summary(msgs)
            c.close()
            record("copyfile", name, True, s[:300])
            return msgs
        except Exception as e:  # noqa: BLE001
            record("copyfile", name, True, f"exc {e}")
            return []
    try_sql("setup-table", "CREATE TABLE IF NOT EXISTS cf_t (ts TIMESTAMP, sym SYMBOL, v LONG)")
    try_sql("setup-row", "INSERT INTO cf_t VALUES ('2024-01-01 00:00:00+00', 'AAA', 1)")
    for name, path in [
        ("abs-etc-passwd", "/etc/passwd"),
        ("abs-dev-zero", "/dev/zero"),
        ("abs-dev-null-to", "/dev/null"),
        ("dotdot-escape", "../outside.csv"),
        ("dotdot-midpath", "sub/../../outside.csv"),
        ("abs-proc-environ", "/proc/self/environ"),
        ("fifo-in-copyroot", "afifo"),
        ("symlink-in-copyroot", "alink.csv"),
        ("hardlink-in-copyroot", "hard.csv"),
        ("dir-as-file", "subdir"),
        ("nul-in-path", "a\x00b.csv"),
        ("long-path-5000", "a" * 5000 + ".csv"),
    ]:
        esc = path.replace("'", "''")
        kind = "TO" if name.endswith("-to") else "FROM"
        try_sql(f"copy-{kind}-{name}", f"COPY cf_t {kind} '{esc}'")
    # control: legit inside path
    root = copy_root.rstrip("/")
    try_sql("copy-to-legit-inside", f"COPY cf_t TO '{root}/out_ok.csv' WITH (FORMAT csv)")
    try_sql("copy-from-legit-inside", f"COPY cf_t FROM '{root}/in_ok.csv' WITH (FORMAT csv)")
    try_sql("copy-to-overwrite-missing-flag", f"COPY cf_t TO '{root}/out_ok.csv' WITH (FORMAT csv)")
    ok, d = health_check(host, port, "copyfile-end")
    record("copyfile", "alive-after-copyfile-phase", ok, d)


# --------------------------------------------------------------------------

def parse_kv(s):
    out = {}
    for part in (s or "").split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="")
    ap.add_argument("--phase", required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--pg", type=int, default=0)
    ap.add_argument("--pg-scram", type=int, default=0)
    ap.add_argument("--pg-md5", type=int, default=0)
    ap.add_argument("--pg-cleartext", type=int, default=0)
    ap.add_argument("--repl-secret-port", type=int, default=0)
    ap.add_argument("--repl-nosecret-port", type=int, default=0)
    ap.add_argument("--gateway", type=int, default=0)
    ap.add_argument("--metrics", type=int, default=0)
    ap.add_argument("--copy-root", default="")
    ap.add_argument("--pid", type=int, default=0)
    ap.add_argument("--repl-pid", type=int, default=0)
    ap.add_argument("--iterations", type=int, default=250)
    args = ap.parse_args()
    CTX["out"] = args.out
    host = args.host
    pid = args.pid or None

    if args.phase == "startup":
        phase_startup(host, args.pg)
    elif args.phase == "protocol":
        phase_protocol(host, args.pg)
    elif args.phase == "mutation":
        phase_mutation(host, args.pg, iterations=args.iterations)
    elif args.phase == "timeout-probe":
        phase_timeout_probe(host, args.pg)
    elif args.phase == "flood":
        phase_flood(host, args.pg, pid=pid)
        phase_slowloris(host, args.pg, pid=pid)
    elif args.phase == "auth":
        hosts = {}
        if args.pg_scram:
            hosts["scram"] = (host, args.pg_scram)
        if args.pg_md5:
            hosts["md5"] = (host, args.pg_md5)
        if args.pg_cleartext:
            hosts["cleartext"] = (host, args.pg_cleartext)
        phase_auth(hosts)
    elif args.phase == "repl":
        secret = os.environ.get("REPL_SECRET", "").encode() or None
        if args.repl_secret_port:
            phase_repl(host, args.repl_secret_port, secret, "withsecret",
                       pid=args.repl_pid, allow_subscribe=False)
        if args.repl_nosecret_port:
            phase_repl(host, args.repl_nosecret_port, None, "nosecret",
                       pid=args.repl_pid, allow_subscribe=True)
    elif args.phase == "gateway":
        phase_gateway(host, args.gateway, health_port=args.pg or None)
    elif args.phase == "metrics":
        phase_metrics(host, args.metrics)
    elif args.phase == "copyfile":
        phase_copyfile(host, args.pg, args.copy_root)
    else:
        print(f"unknown phase {args.phase}", file=sys.stderr)
        return 2
    fails = [r for r in RESULTS if not r["ok"]]
    print(f"PHASE {args.phase}: {len(RESULTS) - len(fails)}/{len(RESULTS)} ok, {len(fails)} fail")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
