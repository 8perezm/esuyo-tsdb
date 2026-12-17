#!/usr/bin/env python3
"""Characterise the extended-protocol / prepared-statement gap (round 4).

Runs the same statement list through:
  * raw simple Query ('Q')
  * raw extended Parse + Describe(S) + Bind + Execute + Sync
  * psycopg3 with prepare=True (named prepared)
  * asyncpg (always prepares)
and separately reproduces psycopg3 auto_prepare after 5 executions.

Target: esuyo trust server on 127.0.0.1:19911 (bootstrap superuser esuyo).
Run on server:
  PYTHONPATH=$HOME/bench/pyclient:$HOME/bench/tools/pylib timeout 240 python3 prepared_gap.py
"""
from __future__ import annotations
import json
import socket
import struct
import time
import traceback

import psycopg

HOST = "127.0.0.1"
PORT = 19911
USER = "esuyo"
DB = "esuyo"


# ----------------------------------------------------------------- raw v3
class Raw:
    def __init__(self):
        self.s = socket.create_connection((HOST, PORT), timeout=10)
        self.buf = b""
        # startup
        body = struct.pack("!I", 196608) + b"user\0" + USER.encode() + b"\0database\0" + DB.encode() + b"\0\0"
        self.s.sendall(struct.pack("!I", len(body) + 4) + body)
        self.read_until_z()

    def recv_exact(self, n):
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError("closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def read_msg(self):
        t = self.recv_exact(1)
        ln = struct.unpack("!I", self.recv_exact(4))[0]
        payload = self.recv_exact(ln - 4) if ln > 4 else b""
        return t, payload

    def read_until_z(self):
        msgs = []
        err = None
        while True:
            try:
                t, p = self.read_msg()
            except Exception as e:
                return msgs, ("XXXX", type(e).__name__ + ": " + str(e))
            msgs.append(chr(t[0]))
            if t == b"E":
                fields = {}
                i = 0
                while i < len(p) and p[i] != 0:
                    code = chr(p[i]); i += 1
                    j = p.find(b"\0", i)
                    fields[code] = p[i:j].decode("utf-8", "replace")
                    i = j + 1
                if err is None:
                    err = (fields.get("C", "?????"), fields.get("M", ""))
            elif t == b"Z":
                return msgs, err

    def simple(self, sql):
        data = sql.encode() + b"\0"
        self.s.sendall(b"Q" + struct.pack("!I", len(data) + 4) + data)
        msgs, err = self.read_until_z()
        return msgs, err

    def extended(self, sql):
        name = b""
        q = sql.encode()
        parse = name + b"\0" + q + b"\0" + struct.pack("!H", 0)
        describe = b"S" + name + b"\0"
        bind = b"\0" + b"\0" + struct.pack("!HHH", 0, 0, 0)
        execute = b"\0" + struct.pack("!I", 0)
        buf = b""
        for tag, body in ((b"P", parse), (b"D", describe), (b"B", bind), (b"E", execute), (b"S", b"")):
            buf += tag + struct.pack("!I", len(body) + 4) + body
        self.s.sendall(buf)
        msgs, err = self.read_until_z()
        return msgs, err

    def close(self):
        try:
            self.s.sendall(b"X" + struct.pack("!I", 4))
            self.s.close()
        except Exception:
            pass


def raw_simple(sql):
    try:
        r = Raw()
        msgs, err = r.simple(sql)
        r.close()
        if err:
            return ("err", err[0], err[1][:180], "".join(msgs))
        return ("ok", "", "", "".join(msgs))
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160], "")


def raw_extended(sql):
    try:
        r = Raw()
        msgs, err = r.extended(sql)
        r.close()
        if err:
            # stage: which responses arrived before E
            seq = "".join(msgs)
            stage = "Parse"
            if "1" in seq:  # ParseComplete
                stage = "Describe/Bind/Execute"
            return ("err", err[0], err[1][:180], stage + " msgs=" + seq)
        return ("ok", "", "", "".join(msgs))
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160], "")


def psycopg_prepared(sql):
    try:
        c = psycopg.connect(host=HOST, port=PORT, user=USER, dbname=DB,
                            autocommit=True, connect_timeout=5)
        try:
            cur = c.execute(sql, prepare=True)
            tag = cur.statusmessage or ""
            # drain if rows/copy
            try:
                if cur.description:
                    cur.fetchall()
            except Exception:
                pass
            return ("ok", "", tag)
        finally:
            c.close()
    except psycopg.Error as e:
        return ("err", e.sqlstate or "?????", str(e).splitlines()[0][:180])
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160])


async def asyncpg_run(sql):
    import asyncpg
    try:
        c = await asyncpg.connect(host=HOST, port=PORT, user=USER, database=DB, timeout=5)
        try:
            r = await c.execute(sql)
            return ("ok", "", str(r))
        finally:
            await c.close()
    except Exception as e:
        state = getattr(e, "sqlstate", None) or "XXXX"
        return ("err", state, str(e).splitlines()[0][:180])


TESTS = [
    # name, sql, prep statements (raw simple, as superuser)
    ("SELECT", "SELECT 1", []),
    ("SELECT table", "SELECT a FROM gap_pt", []),
    ("INSERT", "INSERT INTO gap_pt VALUES (2)", []),
    ("UPDATE", "UPDATE gap_pt SET a = 2 WHERE a = 1", []),
    ("DELETE", "DELETE FROM gap_pt WHERE a = 2", []),
    ("TRUNCATE", "TRUNCATE gap_pt", []),
    ("SELECT pg_class", "SELECT count(*) FROM pg_class WHERE relname = 'gap_pt'", []),
    ("CREATE TABLE", "CREATE TABLE gap_ct (a LONG)",
     ["DROP TABLE IF EXISTS gap_ct"]),
    ("ALTER TABLE", "ALTER TABLE gap_pt ADD COLUMN b LONG", []),
    ("DROP TABLE", "DROP TABLE gap_dt", ["DROP TABLE IF EXISTS gap_dt", "CREATE TABLE gap_dt (a LONG)"]),
    ("CREATE INDEX", "CREATE INDEX gap_ix ON gap_pt (a)", ["DROP INDEX IF EXISTS gap_ix"]),
    ("DROP INDEX", "DROP INDEX gap_ix", ["DROP INDEX IF EXISTS gap_ix", "CREATE INDEX gap_ix ON gap_pt (a)"]),
    ("CREATE VIEW", "CREATE VIEW gap_v AS SELECT a FROM gap_pt", ["DROP VIEW IF EXISTS gap_v"]),
    ("DROP VIEW", "DROP VIEW gap_v", ["DROP VIEW IF EXISTS gap_v", "CREATE VIEW gap_v AS SELECT a FROM gap_pt"]),
    ("CREATE SEQUENCE", "CREATE SEQUENCE gap_seq", ["DROP SEQUENCE IF EXISTS gap_seq"]),
    ("DROP SEQUENCE", "DROP SEQUENCE gap_seq", ["DROP SEQUENCE IF EXISTS gap_seq", "CREATE SEQUENCE gap_seq"]),
    ("CREATE FUNCTION", "CREATE FUNCTION gap_f() RETURNS LONG LANGUAGE sql AS 'SELECT 1'",
     ["DROP FUNCTION IF EXISTS gap_f"]),
    ("CREATE ROLE", "CREATE ROLE gap_r LOGIN PASSWORD 'pw'", ["DROP ROLE IF EXISTS gap_r"]),
    ("CREATE USER", "CREATE USER gap_u LOGIN PASSWORD 'pw'", ["DROP ROLE IF EXISTS gap_u"]),
    ("ALTER ROLE", "ALTER ROLE gap_r PASSWORD 'pw2'",
     ["DROP ROLE IF EXISTS gap_r", "CREATE ROLE gap_r LOGIN PASSWORD 'pw'"]),
    ("DROP ROLE", "DROP ROLE gap_r",
     ["DROP ROLE IF EXISTS gap_r", "CREATE ROLE gap_r LOGIN PASSWORD 'pw'"]),
    ("GRANT SELECT", "GRANT SELECT ON gap_pt TO gap_r",
     ["DROP ROLE IF EXISTS gap_r", "CREATE ROLE gap_r LOGIN"]),
    ("REVOKE SELECT", "REVOKE SELECT ON gap_pt FROM gap_r",
     ["DROP ROLE IF EXISTS gap_r", "CREATE ROLE gap_r LOGIN", "GRANT SELECT ON gap_pt TO gap_r"]),
    ("GRANT role", "GRANT gap_r TO gap_r2",
     ["DROP ROLE IF EXISTS gap_r2", "CREATE ROLE gap_r2 LOGIN", "DROP ROLE IF EXISTS gap_r", "CREATE ROLE gap_r LOGIN"]),
    ("REVOKE role", "REVOKE gap_r FROM gap_r2",
     ["DROP ROLE IF EXISTS gap_r2", "CREATE ROLE gap_r2 LOGIN", "DROP ROLE IF EXISTS gap_r", "CREATE ROLE gap_r LOGIN", "GRANT gap_r TO gap_r2"]),
    ("ALTER DEFAULT PRIV", "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO gap_r",
     ["DROP ROLE IF EXISTS gap_r", "CREATE ROLE gap_r LOGIN"]),
    ("ALTER TABLE OWNER", "ALTER TABLE gap_pt OWNER TO gap_r",
     ["DROP ROLE IF EXISTS gap_r", "CREATE ROLE gap_r LOGIN"]),
    ("SET", "SET application_name = 'x'", []),
    ("SET ROLE", "SET ROLE esuyo", []),
    ("RESET ROLE", "RESET ROLE", []),
    ("SET SESSION AUTH", "SET SESSION AUTHORIZATION esuyo", []),
    ("SHOW", "SHOW server_version", []),
    ("LISTEN", "LISTEN gap_ch", []),
    ("NOTIFY", "NOTIFY gap_ch, 'payload'", []),
    ("UNLISTEN", "UNLISTEN gap_ch", []),
    ("BEGIN", "BEGIN", []),
    ("COMMIT", "COMMIT", []),
    ("ROLLBACK", "ROLLBACK", []),
    ("SAVEPOINT", "SAVEPOINT sp1", []),
    ("EXPLAIN", "EXPLAIN SELECT a FROM gap_pt", []),
    ("DISCARD ALL", "DISCARD ALL", []),
    ("DEALLOCATE ALL", "DEALLOCATE ALL", []),
    ("PREPARE", "PREPARE gap_p AS SELECT 1", []),
    ("COPY TO STDOUT", "COPY gap_pt TO STDOUT", []),
    ("VACUUM", "VACUUM gap_pt", []),
    ("ANALYZE", "ANALYZE gap_pt", []),
    ("COMMENT ON", "COMMENT ON TABLE gap_pt IS 'x'", []),
    ("CREATE SCHEMA", "CREATE SCHEMA gap_s", ["DROP SCHEMA IF EXISTS gap_s"]),
]


def main():
    # baseline world via raw simple
    for s in ["DROP TABLE IF EXISTS gap_pt", "CREATE TABLE gap_pt (a LONG)",
              "INSERT INTO gap_pt VALUES (1)"]:
        raw_simple(s)
    rows = []
    import asyncio
    for name, sql, prep in TESTS:
        def reset():
            for p in prep:
                raw_simple(p)
        reset(); sim = raw_simple(sql)
        reset(); ext = raw_extended(sql)
        reset(); psy = psycopg_prepared(sql)
        reset(); asy = asyncio.run(asyncpg_run(sql))
        reset()
        rows.append(dict(name=name, sql=sql, simple=sim, extended=ext,
                         psycopg_prepared=psy, asyncpg=asy))
        print(f"{name:22} simple={sim[0]}:{sim[1]} ext={ext[0]}:{ext[1]} psy={psy[0]}:{psy[1]} asy={asy[0]}:{asy[1]}")
        if ext[0] != sim[0]:
            print("    EXT DETAIL:", ext[2], ext[3])
        if psy[0] != sim[0]:
            print("    PSY DETAIL:", psy[2])
        if asy[0] != sim[0]:
            print("    ASY DETAIL:", asy[2])
    with open("prepared_gap.json", "w") as f:
        json.dump(rows, f, indent=1)

    # psycopg3 auto_prepare after 5 executions (repro)
    print("\n=== psycopg3 auto_prepare threshold=5 repro ===")
    auto = {}
    try:
        c = psycopg.connect(host=HOST, port=PORT, user=USER, dbname=DB,
                            autocommit=True, prepare_threshold=5, connect_timeout=5)
        for role in ["gap_auto_r"]:
            raw_simple(f"DROP ROLE IF EXISTS {role}")
            raw_simple(f"CREATE ROLE {role} LOGIN")
        seq = []
        for i in range(8):
            try:
                c.execute("GRANT SELECT ON gap_pt TO gap_auto_r")
                seq.append((i + 1, "ok"))
            except Exception as e:
                seq.append((i + 1, "err " + str(getattr(e, "sqlstate", "?")) + " " + str(e).splitlines()[0][:160]))
        auto["GRANT x8"] = seq
        print("GRANT x8:", seq)
        # CREATE ROLE repeated: drop between executions on a separate super conn
        raw_simple("DROP ROLE IF EXISTS gap_auto_c")
        seq = []
        for i in range(8):
            raw_simple("DROP ROLE IF EXISTS gap_auto_c")
            try:
                c.execute("CREATE ROLE gap_auto_c LOGIN PASSWORD 'pw'")
                seq.append((i + 1, "ok"))
            except Exception as e:
                seq.append((i + 1, "err " + str(getattr(e, "sqlstate", "?")) + " " + str(e).splitlines()[0][:160]))
        auto["CREATE ROLE x8"] = seq
        print("CREATE ROLE x8:", seq)
        c.close()
    except Exception as e:
        auto["exception"] = repr(e)
    with open("prepared_auto.json", "w") as f:
        json.dump(auto, f, indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
