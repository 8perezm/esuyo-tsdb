"""Driver: random differential testing of a live esuyo-server over both
PostgreSQL wire protocols against the pure-Python reference.

Run from the repo root on the Linux benchmark host:

    export PATH="$HOME/.cargo/bin:$PATH"
    export PYTHONPATH="$HOME/bench/pyclient:$PWD/scripts"
    python -m sqldiff.harness --server $HOME/bench/wt-query-check/src/target/debug/esuyo-server \
        --cases 2000 --out report.json

A single server (memory and disk modes) is started on loopback with trust
auth, tables are recreated per case, and every case is executed twice: once
with a text cursor (psycopg uses the *simple* query protocol when there are
no parameters) and once with a binary cursor (the *extended* protocol with
binary result formats).  Results are compared to the independent oracle.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path
from typing import Any

import psycopg

from . import generate as G
from . import oracle as O
from . import queries as Q

DSN_USER = "esuyo"

# A single hung query must not stall a thousands-of-cases run.  Alarms bound
# every setup and every statement; a timeout is recorded like any other
# engine error and the next case proceeds.
QUERY_TIMEOUT_SECS = 20.0
SETUP_TIMEOUT_SECS = 45.0


class _QueryTimeout(Exception):
    pass


def _on_alarm(signum, frame):
    raise _QueryTimeout("statement timed out")


def _timed(fn, secs):
    signal.setitimer(signal.ITIMER_REAL, secs)
    try:
        return fn()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, binary: str, data_dir: str, port: int):
        self.binary = binary
        self.data_dir = data_dir
        self.port = port
        self.proc: subprocess.Popen | None = None
        self.log = tempfile.NamedTemporaryFile(prefix="sqldiff-srv-", delete=False,
                                               mode="w+", encoding="utf-8")

    def start(self, timeout_secs: int = 30):
        env = dict(os.environ)
        cmd = [self.binary, "--data-dir", self.data_dir,
               "--listen", f"127.0.0.1:{self.port}", "--auth", "trust",
               "--user", DSN_USER]
        self.proc = subprocess.Popen(cmd, stdout=self.log, stderr=subprocess.STDOUT,
                                     env=env, start_new_session=True)
        deadline = time.time() + timeout_secs
        last = ""
        while time.time() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                raise RuntimeError(f"server exited: {self._log_text()}")
            try:
                with psycopg.connect(self.dsn(), connect_timeout=1):
                    return
            except Exception as e:  # noqa: BLE001
                last = str(e)
                time.sleep(0.05)
        raise RuntimeError(f"server not ready: {last}\n{self._log_text()}")

    def dsn(self) -> str:
        return f"host=127.0.0.1 port={self.port} dbname=esuyo user={DSN_USER}"

    def _log_text(self) -> str:
        try:
            self.log.seek(0)
            return self.log.read()[-4000:]
        except Exception:
            return ""

    def stop(self):
        if self.proc is None:
            return
        try:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.proc = None
        self.log.close()


def create_tables(cur, ds: G.Dataset):
    cur.execute("DROP TABLE IF EXISTS q")
    cur.execute("DROP TABLE IF EXISTS t")
    cl = " CLUSTER BY (sym)" if ds.clustered else ""
    cur.execute(
        "CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, b BOOL, s SMALLINT, "
        "i INTEGER, l LONG, r REAL, f DOUBLE, n NUMERIC(18,2), u UUID)" + cl)
    cur.execute("CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
                "id LONG)" + cl)


def _qvals(row: dict) -> str:
    sym = "NULL" if row["sym"] is None else O._quote(row["sym"])
    ts = row["ts"]
    ts_sql = "NULL" if ts is None else f"'{O.fmt_ts(int(ts))}'"
    px = "NULL" if row["px"] is None else repr(row["px"])
    qty = "NULL" if row["qty"] is None else str(row["qty"])
    return f"({ts_sql}, {sym}, {px}, {qty}, {row['id']})"


def insert_all(cur, ds: G.Dataset):
    for table, rows in (("t", ds.t), ("q", ds.q)):
        if not rows:
            continue
        vals = (O.row_sql(r) for r in rows) if table == "t" else (_qvals(r) for r in rows)
        chunk = []
        for v in vals:
            chunk.append(v)
            if len(chunk) >= 40:
                cur.execute(f"INSERT INTO {table} VALUES " + ", ".join(chunk))
                chunk = []
        if chunk:
            cur.execute(f"INSERT INTO {table} VALUES " + ", ".join(chunk))


def apply_storage(cur, ds: G.Dataset):
    """Apply sealing/compression and the updated/deleted-partition variants."""
    if ds.clustered and ds.sealed and ds.t:
        cur.execute("SEAL TABLE t")
    if ds.clustered and ds.sealed and ds.q:
        cur.execute("SEAL TABLE q")
    if ds.compressed and ds.t:
        cur.execute("COMPRESS TABLE t")


def apply_pre_mutations(cur, ds: G.Dataset):
    """Run a deterministic UPDATE/DELETE 'partition' variant on both the
    engine (via cur) and the in-memory reference (via ds)."""
    if ds.seed % 17 == 3 and ds.t:
        cur.execute("UPDATE t SET f = f + 1.0 WHERE l >= 5")
        for r in ds.t:
            if r["l"] is not None and r["l"] >= 5 and r["f"] is not None:
                r["f"] += 1.0
    elif ds.seed % 17 == 9 and ds.t:
        cur.execute("DELETE FROM t WHERE f < 0")
        ds.t = [r for r in ds.t if not (r["f"] is not None and r["f"] < 0)]


def setup_case(cur, ds: G.Dataset):
    """Set up fresh tables for a case; mutates *ds* to mirror pre-mutations."""
    create_tables(cur, ds)
    insert_all(cur, ds)
    apply_storage(cur, ds)
    apply_pre_mutations(cur, ds)


# ---------------------------------------------------------------------------
# Shrinking (delta debugging): minimize rows + storage flags of a failing case
# ---------------------------------------------------------------------------

def shrink_failure(binary: str, server_mode: str, ds: G.Dataset,
                   query_index: int, protocol: str) -> dict:
    """Greedily remove rows and disable flags while the chosen query still
    disagrees with the reference.  Returns a minimal dataset + query record."""
    cur_ds = ds.clone()

    def fails(candidate: G.Dataset) -> bool:
        return _repro_fails(binary, server_mode, candidate, query_index, protocol)

    if not fails(cur_ds):
        return {"shrank": False, "reason": "failure not reproducible in isolation"}
    changed = True
    while changed:
        changed = False
        # Try halving t rows.
        for frac in (0.5, 0.25, 0.1, 0):
            cand = cur_ds.clone()
            keep = max(0, int(len(cand.t) * frac))
            cand.t = cand.t[:keep]
            if fails(cand):
                cur_ds = cand
                changed = True
                break
        # Try halving q rows.
        for frac in (0.5, 0.25, 0.1, 0):
            cand = cur_ds.clone()
            keep = max(0, int(len(cand.q) * frac))
            cand.q = cand.q[:keep]
            if fails(cand):
                cur_ds = cand
                changed = True
                break
        # Try disabling flags.
        for attr in ("compressed", "sealed", "clustered"):
            cand = cur_ds.clone()
            setattr(cand, attr, False)
            if fails(cand):
                cur_ds = cand
                changed = True
                break
    q = G.queries_for(cur_ds)[query_index]
    return {"shrank": True, "t_rows": len(cur_ds.t), "q_rows": len(cur_ds.q),
            "clustered": cur_ds.clustered, "sealed": cur_ds.sealed,
            "compressed": cur_ds.compressed, "query": q.name, "sql": q.sql,
            "t_sql": [O.row_sql(r) for r in cur_ds.t],
            "q_sql": [_qvals(r) for r in cur_ds.q]}


def _repro_fails(binary: str, mode: str, ds: G.Dataset, idx: int, protocol: str) -> bool:
    port = free_port()
    with tempfile.TemporaryDirectory(prefix="sqldiff-shrink-") as tmp:
        data = ":memory:" if mode == "mem" else os.path.join(tmp, "db")
        srv = Server(binary, data, port)
        try:
            srv.start()
            with psycopg.connect(srv.dsn()) as conn:
                cur = conn.cursor(binary=(protocol == "extended"))
                work = ds.clone()
                setup_case(cur, work)
                q = G.queries_for(work)[idx]
                try:
                    cur.execute(q.sql)
                    got = [list(r) for r in cur.fetchall()]
                    want = q.rows
                    if q.unordered:
                        got, want = O.sort_rows(got), O.sort_rows(want)
                    return not O.rows_equal(got, want)
                except Exception:
                    return True
        except Exception:
            return False
        finally:
            srv.stop()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True)
    ap.add_argument("--cases", type=int, default=100)
    ap.add_argument("--start", type=int, default=0)
    ap.add_argument("--out", default="sqldiff-report.json")
    ap.add_argument("--protocol", choices=["both", "simple", "extended"], default="both")
    ap.add_argument("--shrink", action="store_true", help="shrink each mismatch")
    ap.add_argument("--max-report", type=int, default=40)
    args = ap.parse_args(argv)

    signal.signal(signal.SIGALRM, _on_alarm)
    protocols = ["simple", "extended"] if args.protocol == "both" else [args.protocol]
    servers: dict[str, Server] = {}
    tmpdir = tempfile.mkdtemp(prefix="sqldiff-work-")
    try:
        mem_port, disk_port = free_port(), free_port()
        servers["mem"] = Server(args.server, ":memory:", mem_port)
        servers["disk"] = Server(args.server, os.path.join(tmpdir, "diskdb"), disk_port)
        for s in servers.values():
            s.start()

        report = {"cases": args.cases, "protocols": protocols, "mismatches": [],
                  "errors": [], "counts": {"checked": 0, "mismatch": 0}}
        for case in range(args.start, args.start + args.cases):
            ds = G.gen_dataset(case)
            mode = "mem" if ds.in_memory else "disk"
            srv = servers[mode]
            if mode == "disk":
                # Each case recreates the tables after the previous case's
                # DML.  A single long-lived disk server accumulates WAL
                # apply state across those DROP/CREATE cycles and can hit a
                # replication-log gap, poisoning every later case.  Give
                # every disk case a fresh data dir/server so each one tests
                # the SQL surface in isolation (the durability bug is
                # reported separately).
                srv.stop()
                srv = servers["disk"] = Server(
                    args.server, os.path.join(tmpdir, f"diskdb-{case}"), disk_port)
                srv.start()
            for proto in protocols:
                try:
                    with psycopg.connect(srv.dsn(), autocommit=True) as conn:
                        cur = conn.cursor(binary=(proto == "extended"))
                        work = ds.clone()
                        _timed(lambda: setup_case(cur, work), SETUP_TIMEOUT_SECS)
                        queries = G.queries_for(work)
                        for idx, q in enumerate(queries):
                            try:
                                got = _timed(
                                    lambda: (cur.execute(q.sql),
                                             [list(r) for r in cur.fetchall()])[1],
                                    QUERY_TIMEOUT_SECS,
                                )
                            except Exception as e:  # noqa: BLE001
                                report["errors"].append({
                                    "case": case, "mode": mode, "protocol": proto,
                                    "query": q.name, "sql": q.sql, "error": str(e)})
                                report["counts"]["mismatch"] += 1
                                continue
                            report["counts"]["checked"] += 1
                            want = q.rows
                            if q.unordered:
                                got, want = O.sort_rows(got), O.sort_rows(want)
                            if not O.rows_equal(got, want):
                                rec = {"case": case, "mode": mode, "protocol": proto,
                                       "query": q.name, "sql": q.sql,
                                       "got": repr(got), "want": repr(q.rows)}
                                if args.shrink:
                                    rec["shrunk"] = shrink_failure(
                                        args.server, mode, ds, idx, proto)
                                report["mismatches"].append(rec)
                                report["counts"]["mismatch"] += 1
                except Exception as e:  # noqa: BLE001
                    report["errors"].append({"case": case, "mode": mode,
                                             "protocol": proto,
                                             "error": str(e),
                                             "trace": traceback.format_exc()})
            if (case - args.start + 1) % 50 == 0:
                print(f"case {case - args.start + 1}/{args.cases}: "
                      f"checked={report['counts']['checked']} "
                      f"mismatch={report['counts']['mismatch']}", flush=True)
            if (case - args.start + 1) % 250 == 0:
                # Checkpoint so a killed long run still leaves usable results.
                Path(args.out).write_text(json.dumps(report, indent=2, default=str),
                                          encoding="utf-8")
        Path(args.out).write_text(json.dumps(report, indent=2, default=str),
                                  encoding="utf-8")
        print("SUMMARY", json.dumps(report["counts"]), flush=True)
        print(f"report -> {args.out}", flush=True)
        return 0
    finally:
        for s in servers.values():
            s.stop()
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
