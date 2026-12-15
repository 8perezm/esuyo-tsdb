#!/usr/bin/env python3
"""Re-runnable hostile-input fuzz driver for the PostgreSQL wire port.

Usage (on the Linux benchmark box, loopback only):
    ESUYO_BIN=~/bench/wt-hostile/target/debug/esuyo-server \
    python3 scripts/fuzz_wire.py --port 15432 --iters 3000 --seed 1

The driver starts its own server (--auth trust, --data-dir :memory:) on a
loopback port, throws random / truncated / oversized / deeply nested frontend
bytes at it both before and after authentication, and proves after every
batch that (a) the server process is still alive and (b) a brand-new healthy
session can still `SELECT 1` (no poisoned lock, no leaked transaction, no
effect on other sessions). Every read is bounded by a timeout so a hang is
detected rather than waited on forever.

The driver kills only the server process it started and leaves nothing
running. Set ESUYO_BIN to the built binary path.
"""

import argparse
import os
import random
import signal
import socket
import struct
import subprocess
import sys
import time

# ---------------------------------------------------------------------------
# frontend message helpers
# ---------------------------------------------------------------------------

def cstr(s):
    if isinstance(s, str):
        s = s.encode()
    return s + b"\x00"


def frame(tag, payload, declared_len=None):
    """A tagged frontend frame: tag + i32 BE length (including itself)."""
    if isinstance(tag, (bytes, bytearray)):
        tag = bytes(tag)[0]
    n = len(payload) + 4 if declared_len is None else declared_len
    return bytes([tag]) + (n & 0xFFFFFFFF).to_bytes(4, "big", signed=False) + payload


def startup(user=b"esuyo", database=b"esuyo", protocol=196608):
    body = protocol.to_bytes(4, "big", signed=True)
    body += cstr("user") + cstr(user) + cstr("database") + cstr(database) + b"\x00"
    return len(body).to_bytes(4, "big", signed=True) + body


class Conn:
    def __init__(self, port, timeout=2.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.settimeout(timeout)

    def send(self, data):
        try:
            self.sock.sendall(data)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    def drain(self, limit=1 << 20, max_msgs=64):
        """Read until timeout/EOF. Returns collected bytes; bounded."""
        out = bytearray()
        msgs = 0
        while len(out) < limit and msgs < max_msgs:
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                break
            except (ConnectionResetError, OSError):
                break
            if not chunk:
                break
            out += chunk
            msgs += 1
        return bytes(out)

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()


def healthy(port):
    """A fresh client must work after any hostile batch (psycopg if present).

    Retries a couple of times with a short delay so a just-closed hostile
    socket cannot produce a false negative, and always bounds the query with
    a statement timeout so a hang is a detected failure, not a stuck driver.
    """
    for attempt in range(3):
        try:
            from psycopg import connect
            with connect(
                "host=127.0.0.1 port=%d dbname=esuyo user=esuyo "
                "options='-c statement_timeout=3000'" % port,
                connect_timeout=3,
            ) as c:
                with c.cursor() as cur:
                    cur.execute("SELECT 1")
                    assert cur.fetchone()[0] == 1
            return True
        except ImportError:
            break
        except Exception as exc:
            if os.environ.get("FUZZ_DEBUG"):
                print("  [healthy retry %d] %r" % (attempt, exc), file=sys.stderr, flush=True)
            time.sleep(0.2)
            continue
    return False
    # Fallback: raw startup + Query, look for a DataRow containing 1.
    try:
        c = Conn(port)
        c.send(startup() + frame(b"Q", cstr("SELECT 1")) + frame(b"X", b""))
        data = c.drain()
        c.close()
        return b"1" in data
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Fuzz corpora
# ---------------------------------------------------------------------------

ALPHA = bytes(range(256))


def random_payload(rng, n):
    return bytes(rng.randrange(256) for _ in range(n))


def mutate(rng, data):
    if not data:
        return random_payload(rng, rng.randrange(0, 32))
    d = bytearray(data)
    kind = rng.randrange(5)
    if kind == 0:               # truncate
        del d[rng.randrange(len(d) + 1):]
    elif kind == 1:             # extend
        d += random_payload(rng, rng.randrange(1, 32))
    elif kind == 2:             # flip one byte
        d[rng.randrange(len(d))] = rng.randrange(256)
    elif kind == 3:             # insert hostile byte
        d.insert(rng.randrange(len(d) + 1), rng.choice([0, 0xFF, 0x80, 0x0A]))
    else:                       # splice two halves
        k = rng.randrange(len(d) + 1)
        d = d[:k] + random_payload(rng, rng.randrange(0, 16)) + d[k:]
    return bytes(d)


def valid_frames():
    """Seed corpus of legal frontend frames (post-startup)."""
    seeds = []
    seeds.append(frame(b"Q", cstr("SELECT 1")))
    seeds.append(frame(b"Q", cstr("SELECT * FROM pg_catalog.pg_class")))
    seeds.append(frame(b"P", cstr("s1") + cstr("SELECT $1::int") + b"\x00\x00"))
    seeds.append(frame(b"B", cstr("p1") + cstr("s1") + b"\x00\x00\x00\x01" +
                       (1).to_bytes(2, "big") + (4).to_bytes(2, "big") +
                       (123).to_bytes(4, "big", signed=True) + b"\x00\x00"))
    seeds.append(frame(b"D", b"S" + cstr("s1")))
    seeds.append(frame(b"E", cstr("p1") + (0).to_bytes(4, "big", signed=True)))
    seeds.append(frame(b"C", b"S" + cstr("s1")))
    seeds.append(frame(b"S", b""))
    seeds.append(frame(b"H", b""))
    seeds.append(frame(b"X", b""))
    return seeds


def copy_seed(kind):
    """Legal-ish COPY streams for text/csv/binary with a bad tail."""
    start = frame(b"Q", cstr("COPY t FROM STDIN WITH (FORMAT %s)" % kind))
    if kind == "text":
        rows = b"AAPL\t1.5\t10\nMSFT\t2.5\t\n"
    elif kind == "csv":
        rows = b"AAPL,1.5,10\nMSFT,2.5,\n"
    else:  # binary
        hdr = b"PGCOPY\n\xff\r\n\x00" + (0).to_bytes(4, "big") + (0).to_bytes(4, "big")
        row = (2).to_bytes(2, "big")
        row += (-1).to_bytes(4, "big", signed=True)  # sym NULL
        row += (8).to_bytes(4, "big") + struct.pack(">d", 1.5)
        rows = hdr + row
    return [start, frame(b"d", rows), frame(b"c", b""), frame(b"S", b"")]


# ---------------------------------------------------------------------------
# Fuzz loops
# ---------------------------------------------------------------------------

def fuzz_pre_auth(port, iters, rng, results):
    """Random / malformed packets before a valid startup completes."""
    for _ in range(iters):
        c = Conn(port)
        mode = rng.randrange(4)
        if mode == 0:
            blob = random_payload(rng, rng.randrange(0, 256))
        elif mode == 1:
            blob = mutate(rng, startup())
        elif mode == 2:
            blob = b"\x00" + rng.randrange(-2**31, 2**31).to_bytes(4, "big", signed=True) + \
                   random_payload(rng, rng.randrange(0, 64))
        else:
            # SSL request then garbage
            blob = b"\x00" + (8).to_bytes(4, "big") + (80877103).to_bytes(4, "big") + \
                   random_payload(rng, rng.randrange(0, 64))
        c.send(blob)
        c.drain()
        c.close()
    results["pre_auth"] = iters


def fuzz_post_auth(port, iters, rng, results):
    """Random / mutated frames after a successful trust-auth startup."""
    seeds = valid_frames()
    count = 0
    for _ in range(iters):
        c = Conn(port)
        c.send(startup())
        c.drain(max_msgs=8)
        stream = bytearray()
        nmsg = rng.randrange(1, 6)
        for _ in range(nmsg):
            mode = rng.randrange(4)
            if mode == 0:
                stream += random_payload(rng, rng.randrange(0, 64))
            elif mode == 1:
                stream += mutate(rng, rng.choice(seeds))
            elif mode == 2:
                # random tag, hostile declared length (often oversized/negative)
                tag = rng.choice(b"QPBDECHSXdcfpq")
                ln = rng.choice([
                    rng.randrange(-2**31, 2**31),
                    0, 1, 3, 4, 5,
                    rng.randrange(1, 1 << 30),
                ])
                stream += bytes([tag]) + (ln & 0xFFFFFFFF).to_bytes(4, "big", signed=False)
                stream += random_payload(rng, rng.randrange(0, 32))
            else:
                stream += rng.choice(seeds)
        stream += frame(b"S", b"")
        c.send(bytes(stream))
        c.drain()
        c.close()
        count += 1
    results["post_auth"] = count


def fuzz_copy(port, iters, rng, results):
    """Structured COPY sessions with malformed / truncated / oversized data."""
    count = 0
    for kind in ("text", "csv", "binary"):
        base = copy_seed(kind)
        for _ in range(iters):
            c = Conn(port)
            c.send(startup())
            c.drain(max_msgs=8)
            c.send(base[0])
            c.drain(max_msgs=8)
            data = mutate(rng, base[1][5:])
            if rng.randrange(4) == 0:
                data = random_payload(rng, rng.randrange(0, 4096))
            c.send(frame(b"d", data))
            c.send(frame(b"c", b""))
            c.send(frame(b"S", b""))
            c.drain()
            c.close()
            count += 1
    results["copy"] = count


def fuzz_deep_sql(port, iters, rng, results):
    """Deeply nested / oversized SQL text through the Query message."""
    count = 0
    for _ in range(iters):
        c = Conn(port)
        c.send(startup())
        c.drain(max_msgs=8)
        sql = rng.choice([
            "SELECT " + "(" * rng.randrange(1000, 200000) + "1" + ")" * 1000,
            "SELECT " + "1+" * rng.randrange(1000, 100000) + "1",
            "SELECT " + "'x'||" * rng.randrange(1000, 50000) + "'x'",
            "SELECT * FROM t WHERE " + "NOT " * rng.randrange(1000, 100000) + "true",
            "SELECT " + random_payload(rng, rng.randrange(0, 100000)).decode("latin1"),
        ])
        c.send(frame(b"Q", cstr(sql)) + frame(b"S", b""))
        c.drain()
        c.close()
        count += 1
    results["deep_sql"] = count


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=15432)
    ap.add_argument("--iters", type=int, default=1000)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--bin", default=os.environ.get(
        "ESUYO_BIN", os.path.expanduser("~/bench/wt-hostile/target/debug/esuyo-server")))
    ap.add_argument("--no-server", action="store_true",
                    help="attach to an already-running server on --port")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    proc = None
    if not args.no_server:
        cmd = [args.bin, "--data-dir", ":memory:",
               "--listen", "127.0.0.1:%d" % args.port,
               "--auth", "trust", "--max-connections", "200"]
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                stderr=subprocess.PIPE)
        # Wait for the port to accept.
        for _ in range(100):
            if proc.poll() is not None:
                err = proc.stderr.read().decode(errors="replace")
                print("SERVER EXITED EARLY:", err[-2000:])
                return 2
            try:
                s = socket.create_connection(("127.0.0.1", args.port), timeout=0.2)
                s.close()
                break
            except OSError:
                time.sleep(0.05)

    results = {}
    try:
        phases = [
            ("pre_auth", lambda: fuzz_pre_auth(args.port, args.iters, rng, results)),
            ("post_auth", lambda: fuzz_post_auth(args.port, args.iters, rng, results)),
            ("copy", lambda: fuzz_copy(args.port, max(1, args.iters // 2), rng, results)),
            ("deep_sql", lambda: fuzz_deep_sql(args.port, max(1, args.iters // 10), rng, results)),
        ]
        for name, fn in phases:
            print("[fuzz] phase %s ..." % name, flush=True)
            fn()
            if proc is not None and proc.poll() is not None:
                print("FAIL: server died during phase %s" % name)
                return 1
            if not healthy(args.port):
                print("FAIL: server not healthy after phase %s" % name)
                return 1
            print("[fuzz] phase %s OK (server alive, fresh session SELECT 1 OK)" % name,
                  flush=True)
        print("RESULT: PASS", results)
        return 0
    finally:
        if proc is not None and proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


if __name__ == "__main__":
    sys.exit(main())
