"""Shared helpers for the independent LISTEN/NOTIFY + locking re-review.

Loopback only. Targets are configurable through RN3_* env vars:
  NEW : build under review (default 19851)
  OLD : pre-fix control binary (default 19850)
  PG  : PostgreSQL 18 oracle (default 19810)
"""
import os
import socket
import struct
import time

import psycopg

NEW_PORT = int(os.environ.get("RN3_NEW", "19801"))
OLD_PORT = int(os.environ.get("RN3_OLD", "19802"))
PG_PORT = int(os.environ.get("RN3_PG", "19810"))


def conn(port, autocommit=True, user="esuyo", dbname="esuyo", timeout=5):
    return psycopg.connect(
        f"host=127.0.0.1 port={port} dbname={dbname} user={user}",
        autocommit=autocommit, connect_timeout=timeout,
    )


def pg_conn(autocommit=True):
    return conn(PG_PORT, autocommit=autocommit, user="postgres", dbname="postgres")


def sql(c, text, params=None):
    with c.cursor() as cur:
        cur.execute(text, params)
        try:
            return cur.fetchall()
        except Exception:
            return []


def code(exc):
    return getattr(exc, "sqlstate", None)


def res(name, ok, expected, actual, sev="", note=""):
    tag = "PASS" if ok else "FAIL"
    print(f"[{tag}] {sev:5} {name}: expected={expected!r} actual={actual!r} {note}", flush=True)
    return ok


class Raw:
    def __init__(self, port=NEW_PORT, user="esuyo", dbname="esuyo", timeout=10):
        self.port = port
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.settimeout(timeout)
        body = struct.pack("!i", 196608)
        for k, v in (("user", user), ("database", dbname)):
            body += k.encode() + b"\0" + v.encode() + b"\0"
        body += b"\0"
        self.sock.sendall(struct.pack("!i", len(body) + 4) + body)
        self.read_until_ready()

    def send_raw(self, data):
        self.sock.sendall(data)

    @staticmethod
    def cstr(s):
        if isinstance(s, bytes):
            return s + b"\0"
        return s.encode() + b"\0"

    @staticmethod
    def frame(kind, payload):
        return kind + struct.pack("!i", len(payload) + 4) + payload

    def query(self, text):
        self.send_raw(self.frame(b"Q", self.cstr(text)))

    def parse(self, stmt, sql, oids=()):
        body = self.cstr(stmt) + self.cstr(sql) + struct.pack("!h", len(oids))
        for o in oids:
            body += struct.pack("!i", o)
        return self.frame(b"P", body)

    def bind(self, portal, stmt, params=(), fmts=None, rfmts=()):
        if fmts is None:
            fmts = [0] * len(params)
        body = self.cstr(portal) + self.cstr(stmt)
        body += struct.pack("!h", len(fmts))
        for f in fmts:
            body += struct.pack("!h", f)
        body += struct.pack("!h", len(params))
        for p in params:
            if p is None:
                body += struct.pack("!i", -1)
            else:
                if isinstance(p, str):
                    p = p.encode()
                body += struct.pack("!i", len(p)) + p
        body += struct.pack("!h", len(rfmts))
        for f in rfmts:
            body += struct.pack("!h", f)
        return self.frame(b"B", body)

    def describe(self, target, name=""):
        return self.frame(b"D", target.encode() + self.cstr(name))

    def execute(self, portal="", max_rows=0):
        return self.frame(b"E", self.cstr(portal) + struct.pack("!i", max_rows))

    def sync(self):
        return self.frame(b"S", b"")

    def flush(self):
        return self.frame(b"H", b"")

    def close_msg(self):
        return self.frame(b"C", b"")

    def terminate(self):
        self.send_raw(self.frame(b"X", b""))

    def read_exact(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise EOFError("closed")
            buf += chunk
        return buf

    def read_msg(self, timeout=5):
        self.sock.settimeout(timeout)
        hdr = self.read_exact(5)
        kind = hdr[0:1]
        ln = struct.unpack("!i", hdr[1:5])[0]
        if ln < 4 or ln > 64 * 1024 * 1024:
            raise ValueError(f"bad len {ln}")
        body = self.read_exact(ln - 4)
        return kind, body

    def read_until_ready(self, timeout=10):
        return self.read_until_kinds({b"Z"}, timeout)

    def read_until_kinds(self, kinds, timeout=10):
        out = []
        end = time.time() + timeout
        while time.time() < end:
            try:
                k, p = self.read_msg(max(0.05, end - time.time()))
            except (socket.timeout, TimeoutError):
                break
            out.append((k, p))
            if k in kinds:
                break
        return out

    def simple(self, text, timeout=10):
        self.query(text)
        return self.read_until_ready(timeout)

    def send_extended(self, msgs):
        self.send_raw(b"".join(msgs))

    def drain_for(self, wait=0.4):
        out = []
        end = time.time() + wait
        while time.time() < end:
            try:
                k, p = self.read_msg(max(0.05, end - time.time()))
            except (socket.timeout, TimeoutError):
                break
            except EOFError:
                break
            out.append((k, p))
        return out

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


def kinds(msgs):
    return [k.decode("latin1") for k, _ in msgs]


def _err_field(msgs, field):
    for k, p in msgs:
        if k != b"E":
            continue
        i = 0
        while i < len(p) and p[i] != 0:
            ft = p[i:i + 1]
            j = p.find(b"\0", i + 1)
            if j < 0:
                j = len(p)
            val = p[i + 1:j]
            if ft == field:
                return val.decode("utf-8", "replace")
            i = j + 1
    return None


def err_code(msgs):
    return _err_field(msgs, b"C")


def err_msg(msgs):
    return _err_field(msgs, b"M")


def ready_status(msgs):
    for k, p in msgs:
        if k == b"Z" and p:
            return chr(p[0])
    return None


def notifications(msgs):
    out = []
    for k, p in msgs:
        if k == b"A":
            pid = struct.unpack("!i", p[:4])[0]
            ch, _, rest = p[4:].partition(b"\0")
            pay, _, _ = rest.partition(b"\0")
            out.append((pid, ch.decode("utf-8", "replace"), pay.decode("utf-8", "replace")))
    return out


def rows(msgs):
    out = []
    for k, p in msgs:
        if k != b"D":
            continue
        n = struct.unpack("!h", p[:2])[0]
        i = 2
        row = []
        for _ in range(n):
            ln = struct.unpack("!i", p[i:i + 4])[0]
            i += 4
            if ln < 0:
                row.append(None)
            else:
                row.append(p[i:i + ln].decode("utf-8", "replace"))
                i += ln
        out.append(row)
    return out


def pg_locks(port=NEW_PORT, user="esuyo", dbname="esuyo"):
    """Held/waiting tuple+DDL locks as (table, mode, granted) text rows."""
    with conn(port, user=user, dbname=dbname) as c:
        out = []
        q = (
            "SELECT COALESCE(c.relname, l.relation::text), l.mode, l.granted "
            "FROM pg_locks l LEFT JOIN pg_class c ON c.oid = l.relation "
            "WHERE l.locktype = 'tuple' OR l.mode = 'AccessExclusiveLock' "
            "ORDER BY 1,2"
        )
        try:
            for r in sql(c, q):
                out.append((str(r[0]), str(r[1]), bool(r[2])))
        except Exception as e:
            print("pg_locks query failed:", e, flush=True)
        return out


def wait_until(fn, timeout=5.0, interval=0.05):
    end = time.time() + timeout
    while time.time() < end:
        v = fn()
        if v:
            return v
        time.sleep(interval)
    return None
