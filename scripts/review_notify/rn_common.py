"""Common helpers for the adversarial LISTEN/NOTIFY + locking review.

All targets are loopback-only:
  esuyo : 127.0.0.1:19811  (build under review, copy of review-int11)
  pg18  : 127.0.0.1:19821  (real PostgreSQL 18 oracle)

Nothing here writes outside the reviewer's own ~/bench/wt-review-notify tree.
"""
import os
import socket
import struct
import time

try:
    import psycopg
except ImportError:
    psycopg = None

ESUYO_PORT = int(os.environ.get("RN_ESUYO_PORT", "19811"))
PG18_PORT = int(os.environ.get("RN_PG18_PORT", "19821"))


def conn(port=ESUYO_PORT, autocommit=True, dbname="esuyo", user="esuyo"):
    assert psycopg is not None, "psycopg3 required"
    return psycopg.connect(
        f"host=127.0.0.1 port={port} dbname={dbname} user={user}",
        autocommit=autocommit,
        connect_timeout=5,
    )


def sql(c, text, params=None):
    with c.cursor() as cur:
        cur.execute(text, params)
        try:
            return cur.fetchall()
        except Exception:
            return []


def code(exc):
    return getattr(exc, "sqlstate", None)


# ---------------------------------------------------------------------------
# Minimal raw wire client (so we see 'A' notifications and their wire order)
# ---------------------------------------------------------------------------
class RawConn:
    def __init__(self, port=ESUYO_PORT, user="esuyo", dbname="esuyo"):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.sock.settimeout(10)
        body = struct.pack("!i", 196608)
        for k, v in (("user", user), ("database", dbname)):
            body += k.encode() + b"\0" + v.encode() + b"\0"
        body += b"\0"
        self._send_raw(struct.pack("!i", len(body) + 4) + body)
        self.read_until_ready()

    def _send_raw(self, data):
        self.sock.sendall(data)

    @staticmethod
    def _cstr(s):
        return s.encode() + b"\0"

    def send_query(self, text):
        p = self._cstr(text)
        self._send_raw(b"Q" + struct.pack("!i", len(p) + 4) + p)

    def _read_exact(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise EOFError("closed")
            buf += chunk
        return buf

    def read_msg(self, timeout=5):
        self.sock.settimeout(timeout)
        hdr = self._read_exact(5)
        kind = hdr[0:1]
        length = struct.unpack("!i", hdr[1:5])[0]
        if length < 4 or length > 64 * 1024 * 1024:
            raise ValueError(f"bad len {length}")
        payload = self._read_exact(length - 4)
        return kind, payload

    def read_until_ready(self, timeout=10):
        msgs = []
        end = time.time() + timeout
        while True:
            kind, payload = self.read_msg(max(0.1, end - time.time()))
            msgs.append((kind, payload))
            if kind == b"Z":
                return msgs

    def simple(self, text, timeout=10):
        self.send_query(text)
        return self.read_until_ready(timeout)

    def drain_for(self, kind=b"A", wait=0.5):
        out = []
        end = time.time() + wait
        while time.time() < end:
            try:
                k, p = self.read_msg(max(0.05, end - time.time()))
            except (socket.timeout, TimeoutError):
                break
            if k == kind:
                out.append(p)
            else:
                out.append((k, p))
        return out

    def notification(self, timeout=5):
        kind, payload = self.read_msg(timeout)
        if kind != b"A":
            raise AssertionError(f"expected A got {kind!r}: {payload!r}")
        pid = struct.unpack("!i", payload[:4])[0]
        rest = payload[4:]
        ch, _, rest2 = rest.partition(b"\0")
        pay, _, _ = rest2.partition(b"\0")
        return pid, ch.decode("utf-8", "replace"), pay.decode("utf-8", "replace")

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


def parse_error(msgs):
    for kind, payload in msgs:
        if kind != b"E":
            continue
        fields = {}
        parts = payload.split(b"\0")
        i = 0
        while i + 1 < len(parts) and parts[i]:
            fields[parts[i]] = parts[i + 1]
            i += 2
        return fields.get(b"C", b"?").decode()
    return None


def data_rows(msgs):
    rows = []
    for kind, payload in msgs:
        if kind != b"D":
            continue
        n = struct.unpack("!h", payload[:2])[0]
        i = 2
        row = []
        for _ in range(n):
            ln = struct.unpack("!i", payload[i:i + 4])[0]
            i += 4
            if ln < 0:
                row.append(None)
            else:
                row.append(payload[i:i + ln].decode("utf-8", "replace"))
                i += ln
        rows.append(row)
    return rows


def result(msg, ok, expected, actual, severity="", notes=""):
    tag = "PASS" if ok else "FAIL"
    print(f"[{tag}] {msg}: expected={expected!r} actual={actual!r} "
          f"sev={severity} {notes}", flush=True)
    return ok
