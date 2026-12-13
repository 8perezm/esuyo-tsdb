#!/usr/bin/env python3
"""Row-by-row ingest through the PG protocol: five client shapes.

Measures, against a real ``esuyo-server`` process on loopback with a
disk store (or ``:memory:`` with ``--memory``), the rows/s of:

  a  psycopg3 ``executemany`` (pipelined, prepared after threshold)
  b  psycopg3 ``execute()`` loop, autocommit, preparation disabled
     (unnamed statement per row, one Sync per row)
  c  raw extended protocol, unnamed statement + unnamed portal:
     Parse/Bind/Execute repeated, one Sync per N rows
  d  raw extended protocol, unnamed statement + unnamed portal:
     Parse/Bind/Execute/Sync per row (awaited)
  e  multi-row VALUES (100 rows per statement, literal SQL)

plus two diagnostic raw shapes (not part of the headline five):

  cobj  like (c) but symbols are distinct per row (dictionary growth)
  cnamed like (c) but the statement is parsed once under a name and
        only Bind/Execute repeat (isolates the per-row Parse cost)

Usage (run on the bench host, loopback only):

    PYTHONPATH=~/bench/pyclient python3 scripts/insert_path_bench.py \
        --bin ~/bench/wt-insert-path/target/release/esuyo-server \
        --work-dir ~/bench/wt-insert-path/bench-data \
        --rows 20000 --sync-per 1000

Each case inserts into its own table (same schema) so counts are
independent.  A 200-row warmup per case is excluded from timing.
"""

import argparse
import os
import shutil
import socket
import struct
import subprocess
import sys
import time

SQL_PARAM = "INSERT INTO {t} (ts, sym, px, qty) VALUES ($1,$2,$3,$4)"
SQL_PSY = "INSERT INTO {t} (ts, sym, px, qty) VALUES (%s,%s,%s,%s)"
OIDS = [1114, 1043, 701, 20]  # timestamp, varchar, float8, int8


def make_rows(n, distinct=False, sym_pool=1000):
    rows = []
    for i in range(n):
        sym = f"S{i:07d}" if distinct else f"S{i % sym_pool:04d}"
        ts = f"2026-12-11 12:{i // 3600 % 60:02d}:{i // 60 % 60:02d}"
        # seconds field above wraps every hour; append microseconds via
        # a varying minute instead so timestamps stay distinct-ish.
        ts = f"2026-12-11 {10 + (i // 3600) % 10:02d}:{(i // 60) % 60:02d}:{i % 60:02d}"
        rows.append((ts, sym, 100.0 + (i % 977) * 0.01, i))
    return rows


def wire_frame(kind, payload):
    return kind + struct.pack("!I", len(payload) + 4) + payload


def cstr(s):
    return s.encode() + b"\x00"


def parse_msg(name, sql):
    payload = cstr(name) + cstr(sql) + struct.pack("!H", len(OIDS))
    for oid in OIDS:
        payload += struct.pack("!I", oid)
    return wire_frame(b"P", payload)


def bind_msg(portal, stmt, params):
    payload = cstr(portal) + cstr(stmt)
    payload += struct.pack("!H", 0)  # all text format
    payload += struct.pack("!H", len(params))
    for p in params:
        if p is None:
            payload += struct.pack("!i", -1)
        else:
            b = str(p).encode()
            payload += struct.pack("!I", len(b)) + b
    payload += struct.pack("!H", 0)  # all text results
    return wire_frame(b"B", payload)


def exec_msg(portal):
    return wire_frame(b"E", cstr(portal) + struct.pack("!I", 0))


def sync_msg():
    return wire_frame(b"S", b"")


def flush_msg():
    return wire_frame(b"H", b"")


class RawPg:
    """Minimal trust-auth raw client: startup + framed reads."""

    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        body = struct.pack("!I", 196608)
        for k, v in (("user", "esuyo"), ("database", "esuyo")):
            body += cstr(k) + cstr(v)
        body += b"\x00"
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        self.buf = b""
        self.read_until_ready()

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("server closed connection")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def read_until_ready(self):
        kinds = []
        errors = []
        while True:
            head = self._read_exact(5)
            kind = head[0:1]
            length = struct.unpack("!I", head[1:5])[0]
            payload = self._read_exact(length - 4)
            kinds.append(kind)
            if kind == b"E":
                errors.append(payload)
            if kind == b"Z":
                return kinds, errors

    def close(self):
        try:
            self.sock.sendall(wire_frame(b"X", b""))
        except OSError:
            pass
        self.sock.close()


def raw_pipeline(port, table, rows, sync_per, named=False, distinct=False):
    """(c)/(d) shape. sync_per=1 makes it the awaited per-row shape."""
    raw = RawPg(port)
    sql = SQL_PARAM.format(t=table)
    counts = {b"1": 0, b"2": 0, b"C": 0, b"E": 0}
    start = time.perf_counter()
    txn = b""
    stmt_name = "ins1" if named else ""
    if named:
        raw.sock.sendall(parse_msg(stmt_name, sql) + sync_msg())
        raw.read_until_ready()
    for i, r in enumerate(rows):
        if not named:
            txn += parse_msg(stmt_name, sql)
        txn += bind_msg("", stmt_name, r) + exec_msg("")
        if (i + 1) % sync_per == 0 or i == len(rows) - 1:
            txn += sync_msg()
            raw.sock.sendall(txn)
            txn = b""
            kinds, errors = raw.read_until_ready()
            for k in kinds:
                if k in counts:
                    counts[k] += 1
            if errors:
                raise RuntimeError(f"raw pipeline error at row {i}: {errors!r}")
    elapsed = time.perf_counter() - start
    raw.close()
    return elapsed, counts


def wait_ready(port, timeout_s=30.0):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--work-dir", required=True)
    ap.add_argument("--port", type=int, default=15433)
    ap.add_argument("--rows", type=int, default=20000)
    ap.add_argument("--warmup", type=int, default=200)
    ap.add_argument("--sync-per", type=int, default=1000)
    ap.add_argument("--values-per-stmt", type=int, default=100)
    ap.add_argument("--memory", action="store_true", help=":memory: store (diagnostic)")
    ap.add_argument("--keep-data", action="store_true")
    ap.add_argument("--only", default="", help="comma list of case letters to run")
    ap.add_argument("--label", default="")
    args = ap.parse_args()

    if os.path.exists(args.work_dir) and not args.memory:
        shutil.rmtree(args.work_dir)
    data_dir = ":memory:" if args.memory else args.work_dir
    env = dict(os.environ)
    if args.label:
        env["ESUYO_BENCH_LABEL"] = args.label
    proc = subprocess.Popen(
        [args.bin, "--data-dir", data_dir, "--listen", f"127.0.0.1:{args.port}",
         "--auth", "trust", "--user", "esuyo"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env,
    )
    only = {c.strip() for c in args.only.split(",") if c.strip()}
    results = []
    try:
        if not wait_ready(args.port):
            raise RuntimeError("server did not come up")
        import psycopg  # noqa: E402  (PYTHONPATH points at ~/bench/pyclient)

        dsn = f"host=127.0.0.1 port={args.port} user=esuyo dbname=esuyo"
        setup = psycopg.connect(dsn, autocommit=True)
        scur = setup.cursor()
        cases = {}

        def fresh(table):
            scur.execute("DROP TABLE IF EXISTS " + table)
            scur.execute(
                f"CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, "
                "px DOUBLE, qty LONG)")

        def timed(name, table, fn):
            fresh(table)
            rows = make_rows(args.rows)
            # warmup + its count is discarded with a fresh table below
            fn(rows[: args.warmup], table, warmup=True)
            fresh(table)
            t0 = time.perf_counter()
            fn(rows, table)
            elapsed = time.perf_counter() - t0
            n = scur.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            rps = args.rows / elapsed if elapsed > 0 else float("inf")
            cases[name] = (elapsed, rps, n)
            results.append((name, args.rows, elapsed, rps, n))
            print(f"RESULT label={args.label or '-'} case={name} rows={args.rows} "
                  f"secs={elapsed:.3f} rows_per_s={rps:.0f} count={n}", flush=True)

        def run_a(rows_, table, warmup=False):
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.executemany(SQL_PSY.format(t=table), rows_)

        def run_b(rows_, table, warmup=False):
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.prepare_threshold = None  # unnamed statements
                with conn.cursor() as cur:
                    for r in rows_:
                        cur.execute(SQL_PSY.format(t=table), r)

        def run_e(rows_, table, warmup=False):
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    per = args.values_per_stmt
                    for base in range(0, len(rows_), per):
                        chunk = rows_[base: base + per]
                        vals = ",".join(
                            f"('{ts}','{sym}',{px},{qty})" for ts, sym, px, qty in chunk)
                        cur.execute(f"INSERT INTO {table} VALUES {vals}")

        if not only or "a" in only:
            timed("a_executemany", "ta", run_a)
        if not only or "b" in only:
            timed("b_execute_loop_autocommit", "tb", run_b)
        if not only or "c" in only:
            timed("c_raw_unnamed_pipeline", "tc",
                  lambda rows_, t, warmup=False: raw_pipeline(
                      args.port, t, rows_, args.sync_per))
        if not only or "d" in only:
            timed("d_raw_unnamed_sync_per_row", "td",
                  lambda rows_, t, warmup=False: raw_pipeline(
                      args.port, t, rows_, 1))
        if not only or "e" in only:
            timed("e_multirow_values", "te", run_e)
        if not only or "cobj" in only:
            timed("cobj_raw_unnamed_distinct_symbols", "tcobj",
                  lambda rows_, t, warmup=False: raw_pipeline(
                      args.port, t, make_rows(len(rows_), distinct=True),
                      args.sync_per))
        if not only or "cnamed" in only:
            timed("cnamed_raw_named_pipeline", "tcn",
                  lambda rows_, t, warmup=False: raw_pipeline(
                      args.port, t, rows_, args.sync_per, named=True))
        if not only or "dnamed" in only:
            timed("dnamed_raw_named_sync_per_row", "tdn",
                  lambda rows_, t, warmup=False: raw_pipeline(
                      args.port, t, rows_, 1, named=True))
        if not only or "ponly" in only:
            def parse_only(rows_, t, warmup=False):
                raw = RawPg(args.port)
                sql = SQL_PARAM.format(t=t)
                start = time.perf_counter()
                txn = b""
                for i in range(len(rows_)):
                    txn += parse_msg("", sql)
                    if (i + 1) % args.sync_per == 0 or i == len(rows_) - 1:
                        txn += sync_msg()
                        raw.sock.sendall(txn)
                        txn = b""
                        raw.read_until_ready()
                raw.close()
                return time.perf_counter() - start
            # parse_only inserts nothing; time it directly (no count check)
            fresh("tpo")
            elapsed = parse_only(make_rows(args.rows), "tpo")
            print(f"RESULT label={args.label or '-'} case=parse_only_unnamed "
                  f"rows={args.rows} secs={elapsed:.3f} "
                  f"rows_per_s={args.rows / elapsed:.0f} count=0", flush=True)
            results.append(("parse_only_unnamed", args.rows, elapsed,
                            args.rows / elapsed, 0))

        setup.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        if not args.keep_data and not args.memory and os.path.exists(args.work_dir):
            shutil.rmtree(args.work_dir, ignore_errors=True)

    print(f"{'case':38s} {'rows':>8s} {'secs':>8s} {'rows/s':>12s} {'count':>8s}")
    for name, rows, elapsed, rps, n in results:
        print(f"{name:38s} {rows:8d} {elapsed:8.3f} {rps:12.0f} {n:8d}")
    return 0 if all(n == r for name, r, _, _, n in results
                    if not name.startswith("parse_only")) else 1


if __name__ == "__main__":
    sys.exit(main())
