#!/usr/bin/env python3
"""Shared helpers for the adversarial index review harness.

Runs real esuyo-server processes on loopback and drives them with psycopg 3.
Only processes started by this module are ever killed.  All work stays under
~/bench/wt-review-indexes on the remote host.
"""
import os
import pathlib
import shutil
import sys
import time

import psycopg

HERE = pathlib.Path(__file__).resolve().parent
# chaos_util.py is copied next to this module on the remote host.
sys.path.insert(0, str(HERE))
for _cand in (HERE, HERE.parent, HERE.parent / "scripts"):
    if (_cand / "chaos_util.py").is_file():
        sys.path.insert(0, str(_cand))
        break
import chaos_util as cu  # noqa: E402

BIN = pathlib.Path(os.environ.get(
    "ESUYO_BIN", pathlib.Path.home() / "bench" / "wt-review-indexes" / "esuyo-server"))
WORK = pathlib.Path(os.environ.get(
    "ESUYO_WORK", pathlib.Path.home() / "bench" / "wt-review-indexes" / "work"))


def rowkey(r):
    """Deterministic sort key for a heterogeneous tuple (None sorts first)."""
    return tuple((0, "") if x is None else (1, str(x)) for x in r)


def sorted_rows(rows):
    return sorted(rows, key=rowkey)


class Server:
    """One esuyo-server process we own."""

    def __init__(self, name, extra_args=(), port=None, data_dir=None, env=None,
                 fresh=True, bin=None):
        self.name = name
        WORK.mkdir(parents=True, exist_ok=True)
        self.dir = pathlib.Path(data_dir) if data_dir else WORK / name
        if fresh and self.dir.exists():
            shutil.rmtree(self.dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.port = port if port else cu.free_port()
        self.log = WORK / (name + ".log")
        self.proc = None
        self.env = dict(os.environ)
        if env:
            self.env.update(env)
        args = [str(bin or BIN), "--data-dir", str(self.dir), "--listen",
                f"127.0.0.1:{self.port}", "--auth", "trust", "--max-connections", "60",
                "--statement-timeout-ms", "30000"] + [str(a) for a in extra_args]
        self.args = args
        self.proc = cu.spawn(args, self.log, env=self.env)

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def wait_ready(self, timeout=40):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if not self.alive():
                tail = ""
                try:
                    tail = self.log.read_text(errors="replace")[-2000:]
                except Exception:
                    pass
                raise RuntimeError(f"{self.name} died at startup\ntail:\n{tail}")
            try:
                c = psycopg.connect(self.dsn(), connect_timeout=2)
                c.close()
                return self
            except Exception as e:
                last = e
                time.sleep(0.15)
        raise RuntimeError(f"{self.name} not ready after {timeout}s: {last}")

    def dsn(self):
        return f"host=127.0.0.1 port={self.port} dbname=esuyo user=esuyo"

    def conn(self, autocommit=True, timeout=30):
        for _ in range(30):
            try:
                c = psycopg.connect(self.dsn(), autocommit=autocommit,
                                    connect_timeout=3)
                c.execute("SET statement_timeout = '30000'")
                return c
            except Exception:
                time.sleep(0.1)
        raise RuntimeError(f"cannot connect to {self.name}")

    def stop(self):
        cu.terminate(self.proc)
        self.proc = None

    def kill(self):
        """Hard SIGKILL of just our process group."""
        cu.terminate(self.proc)
        self.proc = None

    def restart(self):
        """SIGKILL and respawn on the SAME data dir and args (no wipe)."""
        cu.terminate(self.proc)
        self.proc = cu.spawn(self.args, self.log, env=self.env)
        self.wait_ready()
        return self.conn()

    def tail_log(self, n=25):
        try:
            return "\n".join(self.log.read_text(errors="replace").splitlines()[-n:])
        except Exception:
            return ""


def q(conn, sql, params=None):
    """Execute; return list of tuples for result sets, else []."""
    with conn.cursor() as cur:
        cur.execute(sql, params)
        if cur.description is None:
            return []
        return cur.fetchall()


def one(conn, sql, params=None):
    rows = q(conn, sql, params)
    return rows[0][0] if rows else None


class SqlError(Exception):
    def __init__(self, code, msg, sql):
        self.code = code
        self.msg = msg
        self.sql = sql
        super().__init__(f"[{code}] {msg} :: {sql[:160]}")


def try_sql(conn, sql, params=None):
    """Run SQL; return (ok, rows_or_error).  Never raises on SQL errors."""
    try:
        return True, q(conn, sql, params)
    except psycopg.Error as e:
        code = None
        d = getattr(e, "diag", None)
        if d is not None:
            code = d.sqlstate
        msg = str(e).splitlines()[0] if str(e) else repr(e)
        return False, SqlError(code, msg, sql)


def must(conn, sql, params=None):
    ok, res = try_sql(conn, sql, params)
    if not ok:
        raise AssertionError(f"statement failed: {res}")
    return res


def accept(conn, sql, params=None):
    """Expect success; raise with detail on failure."""
    ok, res = try_sql(conn, sql, params)
    if not ok:
        raise AssertionError(f"expected success but got {res}")
    return res


def reject(conn, sql, code=None, params=None):
    """Expect failure (optionally with a specific SQLSTATE); return error."""
    ok, res = try_sql(conn, sql, params)
    if ok:
        raise AssertionError(f"expected rejection but succeeded: {sql}")
    if code is not None and res.code != code:
        raise AssertionError(f"expected {code} but got {res.code}: {res}")
    return res


def wait_index_ready(conn, probe, name, timeout=25):
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        q(conn, probe)  # actual query schedules builds
        plan = "\n".join(r[0] or "" for r in q(conn, "EXPLAIN " + probe))
        if f"Index Scan using {name}" in plan and "(ready)" in plan:
            return plan
        last = plan
        time.sleep(0.1)
    raise AssertionError(f"index {name} not ready; plan:\n{last}")


def explain(conn, sql, json=False):
    pre = "EXPLAIN (FORMAT JSON) " if json else "EXPLAIN "
    return "\n".join((r[0] or "") for r in q(conn, pre + sql))
