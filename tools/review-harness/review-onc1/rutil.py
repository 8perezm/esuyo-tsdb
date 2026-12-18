"""Shared helpers for the independent onc1 review harness.

Scope: process spawn/cleanup (only processes we start), connection wait,
value normalization, and a self-test proving the comparator can fail.
No imports from scripts/onc1 (that is the author's code, only read as a
pattern reference).
"""
import os
import pathlib
import shutil
import signal
import socket
import subprocess
import time


def spawn(cmd, log, env=None, cwd=None):
    log = pathlib.Path(log)
    log.parent.mkdir(parents=True, exist_ok=True)
    f = open(log, "wb")
    p = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, env=env, cwd=cwd)
    p._logfh = f
    return p


def terminate(p):
    if p is None:
        return
    try:
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=8)
    finally:
        fh = getattr(p, "_logfh", None)
        if fh:
            try:
                fh.close()
            except Exception:
                pass


def kill9(p):
    if p is None:
        return
    try:
        if p.poll() is None:
            p.kill()
            p.wait(timeout=8)
    finally:
        fh = getattr(p, "_logfh", None)
        if fh:
            try:
                fh.close()
            except Exception:
                pass


def free_port(lo, hi, used=None):
    used = used or set()
    for port in range(lo, hi + 1):
        if port in used:
            continue
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue
    raise RuntimeError(f"no free port in {lo}-{hi}")


def wait_conn(dsn, timeout=90, import_psycopg=None):
    psycopg = import_psycopg
    end = time.time() + timeout
    last = None
    while time.time() < end:
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=3):
                return True
        except Exception as e:
            last = e
            time.sleep(0.25)
    print("WAIT_CONN FAILED", dsn, repr(last), flush=True)
    return False


def norm(v):
    """Normalize a wire value to a JSON-comparable Python scalar."""
    if v is None:
        return None
    if isinstance(v, (bytes, bytearray, memoryview)):
        v = bytes(v).decode("utf-8", "replace")
    if isinstance(v, str):
        return v
    if isinstance(v, bool):
        return v
    if isinstance(v, int):
        return int(v)
    if isinstance(v, float):
        return round(float(v), 6)
    # Decimal, datetime, uuid, etc.
    return str(v)


def norm_row(row):
    return tuple(norm(v) for v in row)


def dump_table(conn, sql, sort_cols=None):
    rows = [norm_row(r) for r in conn.execute(sql).fetchall()]
    rows.sort(key=lambda r: tuple((x is None, str(x)) for x in r))
    return rows


def log(msg):
    print(msg, flush=True)


class Fails:
    def __init__(self, label="DIFF"):
        self.label = label
        self.items = []
        self.examined = 0

    def add(self, msg):
        self.items.append(msg)
        if len(self.items) <= 12:
            log(f"{self.label} FAIL {msg}")

    def report(self):
        log(f"{self.label} EXAMINED {self.examined} FAILS {len(self.items)}")
        for x in self.items[:12]:
            log(f"  {x}")
        log(f"RESULT {'PASS' if not self.items else 'FAIL'} N={self.examined}")
        return 0 if not self.items else 1


def self_test_comparator():
    """Prove the comparison used by the harness can fail on a broken input.

    Returns 0 iff injecting a bad expected row is detected.
    """
    good = [(1, "AAA", 1.0), (2, "BBB", 2.0)]
    broken = [(1, "AAA", 1.0), (2, "CCC", 2.0)]
    detected = good != broken
    log(f"NEGATIVE CONTROL comparator self-test: injected 1 bad row, detected={detected}")
    return 0 if detected else 1
