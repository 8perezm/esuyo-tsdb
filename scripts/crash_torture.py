"""Crash-consistency torture harness (Linux, subprocess based).

Runs a real esuyo-server (standalone / manual leader+replica / 3-node
Raft), drives deterministic INSERT batches (multi-partition and
single-partition), CREATE/DROP/OR-REPLACE churn, SEAL TABLE on a
clustered table, and brand-new symbols in every batch, then SIGKILLs
server processes at seeded-random moments, restarts them, and verifies:

  * every client-acknowledged write is present after restart
    (in the modes that promise it: standalone WAL batch/always/none
    under process kill, manual --ack-mode replicas=1, Raft quorum);
  * no partial statement is visible: settled counts are exact batch
    multiples and the row stream is an exact deterministic prefix
    (sum checks per table);
  * CREATE OR REPLACE is never "table missing": the victim table is
    always present with one coherent schema version;
  * the symbol dictionary and the column files agree (offline audit of
    the data dir while quiesced: column lengths equal per partition,
    every symbol index < dictionary size, schemas agree);
  * the server starts after every kill (no wedged replay).

COPY is deliberately not used (it is being rewritten elsewhere).

Disk-full is simulated with RLIMIT_FSIZE (`ulimit -f`) on the server
process in --mode diskfull: the WAL segment eventually hits the limit,
appends fail (or the process dies on SIGXFSZ); after a restart without
the limit the acked prefix must be intact and ingest must resume.

Usage (Linux):
  ESUYO_BIN=/path/to/esuyo-server PYTHONPATH=~/bench/pyclient \
  python3 scripts/crash_torture.py --mode standalone --seed 7 --cycles 6

Exit code 0 iff no invariant failed. All anomalies are collected and
printed with reproductions (seed/cycle/acked/settled) at the end.
"""
import argparse
import datetime
import hashlib
import os
import pathlib
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time

import psycopg

BATCH = 50
SYMS = [f"SYM{i:02d}" for i in range(20)]
BASE = datetime.datetime(2026, 12, 11, 0, 0, 0)
DAY = datetime.datetime(2026, 6, 15, 0, 0, 0)
CT_DAY = datetime.datetime(2026, 3, 1, 0, 0, 0)

FAILURES = []
WARNINGS = []


def fail(msg):
    FAILURES.append(msg)
    print(f"FAIL: {msg}", flush=True)


def warn(msg):
    WARNINGS.append(msg)
    print(f"WARN: {msg}", flush=True)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


# ---------------------------------------------------------------------------
# Deterministic row streams (one per table). Index i is global per table;
# the settled count n must always be an exact prefix rows[0:n].
# ---------------------------------------------------------------------------

def trades_row(i):
    # 20000s apart: almost every row lands on a new day-partition, so
    # each INSERT spans many partitions. First row of each batch
    # introduces a brand-new symbol.
    ts = BASE + datetime.timedelta(seconds=i * 20000)
    if i % BATCH == 0:
        sym = f"NEW{i // BATCH:05d}"
    else:
        sym = SYMS[i % 20]
    return (ts.strftime("%Y-%m-%d %H:%M:%S.") + f"{(i * 13) % 1000:03d}",
            sym, (i * 7919 % 100000) / 100.0, i % 997 + 1)


def single_row(j):
    # All rows inside one calendar day (single partition).
    ts = DAY + datetime.timedelta(seconds=j % 80000)
    if j % BATCH == 0:
        sym = f"SNEW{j // BATCH:05d}"
    else:
        sym = SYMS[(j * 7) % 20]
    return (ts.strftime("%Y-%m-%d %H:%M:%S"), sym, (j * 104729 % 100000) / 100.0, j % 89 + 1)


def ct_row(k):
    # Clustered table rows: one day, timestamps cycling within the day.
    ts = CT_DAY + datetime.timedelta(seconds=(k * 37) % 80000)
    return (ts.strftime("%Y-%m-%d %H:%M:%S"), SYMS[k % 20], (k % 100000) / 10.0, k % 13 + 1)


class Prefix:
    """Exact prefix sums for a row function, grown lazily."""

    def __init__(self, fn):
        self.fn = fn
        self.px = [0.0]
        self.qty = [0]
        self.symcounts = [{}]

    def ensure(self, n):
        while len(self.px) <= n:
            i = len(self.px) - 1  # px[0]=0 sentinel; next row index
            _ts, sym, px, qty = self.fn(i)
            self.px.append(self.px[-1] + px)
            self.qty.append(self.qty[-1] + qty)
            d = dict(self.symcounts[-1])
            d[sym] = d.get(sym, 0) + 1
            self.symcounts.append(d)


TRADES_P = Prefix(trades_row)
SINGLE_P = Prefix(single_row)
CT_P = Prefix(ct_row)


def batch_sql(table, fn, lo, hi):
    vals = ",".join(f"('{t}','{s}',{p},{q})" for t, s, p, q in (fn(i) for i in range(lo, hi)))
    return f"INSERT INTO {table} VALUES " + vals


# ---------------------------------------------------------------------------
# Process management (own PIDs only; whole process group SIGKILLed).
# ---------------------------------------------------------------------------

class Node:
    def __init__(self, name, work):
        self.name = name
        self.dir = work / name
        self.logpath = work / f"{name}.log"
        self.proc = None
        self.pg = free_port()
        self.repl = free_port()
        self.rlimit_blocks = None

    def start(self, exe, extra_args):
        args = [exe, "--data-dir", str(self.dir), "--listen", f"127.0.0.1:{self.pg}",
                "--auth", "trust", "--node-id", self.name] + extra_args
        log = open(self.logpath, "ab")
        if self.rlimit_blocks:
            # RLIMIT_FSIZE in 1024-byte blocks (bash `ulimit -f`).
            cmd = ["bash", "-c",
                   f"ulimit -f {self.rlimit_blocks}; exec " +
                   " ".join(f"'{a}'" for a in args)]
            self.proc = subprocess.Popen(cmd, stdout=log, stderr=log,
                                         start_new_session=True)
        else:
            self.proc = subprocess.Popen(args, stdout=log, stderr=log,
                                         start_new_session=True)
        print(f"  started {self.name} pid={self.proc.pid} pg={self.pg} repl={self.repl}",
              flush=True)
        self.wait_up()

    def wait_up(self, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                tail = ""
                try:
                    tail = self.logpath.read_text(errors="replace")[-1500:]
                except Exception:
                    pass
                raise SystemExit(f"{self.name} exited rc={self.proc.returncode} before "
                                 f"listening\n--- log tail ---\n{tail}")
            try:
                conn(self.pg).close()
                return
            except Exception:
                time.sleep(0.15)
        raise SystemExit(f"{self.name} did not come up within {timeout}s")

    def kill9(self, tag=""):
        p = self.proc
        if p is None:
            return
        if p.poll() is None:
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except Exception:
                try:
                    p.kill()
                except Exception:
                    pass
        try:
            p.wait(timeout=15)
        except Exception:
            pass
        print(f"  SIGKILL {self.name} {tag} (pid {p.pid}, rc={p.returncode})", flush=True)

    def alive(self):
        return self.proc is not None and self.proc.poll() is None


def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo "
                           f"connect_timeout=5", autocommit=True)


def sql(port, text, retries=1):
    last = None
    for _ in range(retries):
        try:
            with conn(port) as c:
                cur = c.execute(text)
                return cur.fetchall() if cur.description else []
        except Exception as e:
            last = e
            time.sleep(0.2)
    raise last


def table_columns(port, table):
    """Column names of `table` via a LIMIT 0 probe, or None if absent."""
    try:
        with conn(port) as c:
            cur = c.execute(f"SELECT * FROM {table} LIMIT 0")
            return [d.name for d in cur.description] if cur.description else []
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Offline data-dir audit.
# ---------------------------------------------------------------------------

WIDTHS = {"bool": 1, "long": 8, "float": 8, "symbol": 4, "timestamp": 8}
TYPE_ALIASES = {"bigint": "long", "int": "long", "integer": "long",
                "double": "float", "real": "float", "varchar": "symbol",
                "text": "symbol"}


def audit_dir(root, strict, tag):
    """Check dictionary/column agreement under `root`.

    strict=True (server quiesced after a restart): column files must
    agree exactly, sym file must end with newline, schemas consistent.
    strict=False (just SIGKILLed, pre-recovery): torn shapes allowed;
    only shapes recovery cannot explain are failures.
    """
    root = pathlib.Path(root)
    problems = []
    sym_path = root / "sym"
    sym_lines = []
    torn_sym = False
    if sym_path.exists():
        data = sym_path.read_bytes()
        if data and not data.endswith(b"\n"):
            torn_sym = True
            if strict:
                problems.append(f"{tag}: sym file has torn final line")
        text = data.decode("utf-8", errors="replace")
        sym_lines = [ln for ln in text.split("\n")]
        if sym_lines and sym_lines[-1] == "":
            sym_lines.pop()
        if torn_sym and sym_lines:
            # last partial line is not a complete symbol
            sym_lines = sym_lines[:-1]
    n_syms = len(sym_lines)
    schemas = {}
    for date_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        if not date_dir.name[0].isdigit():
            continue
        for tdir in sorted(p for p in date_dir.iterdir() if p.is_dir()):
            schema_file = tdir / ".schema"
            if not schema_file.exists() or schema_file.stat().st_size == 0:
                # Torn-create orphan (preflight created the dir, the WAL
                # frame was torn, recovery ignores it by design) is fine
                # only while it holds no data. Data under a missing
                # schema would be invisible = real corruption.
                has_data = any(f.stat().st_size > 0 for f in tdir.iterdir()
                               if f.is_file() and not f.name.startswith("."))
                msg = (f"{tag}: partition {date_dir.name}/{tdir.name} has missing/empty "
                       f".schema (orphan torn-create dir, holds data={has_data})")
                if has_data:
                    problems.append(msg)
                else:
                    warn(msg)
                continue
            cols = []
            ok = True
            for line in schema_file.read_text(errors="replace").splitlines():
                line = line.strip()
                if not line:
                    continue
                if ":" not in line:
                    ok = False
                    problems.append(f"{tag}: bad .schema line {line!r} in {tdir}")
                    continue
                nm, ty = line.split(":", 1)
                ty = TYPE_ALIASES.get(ty.strip().lower(), ty.strip().lower())
                cols.append((nm.strip(), ty))
            if not ok or not cols:
                continue
            prev = schemas.setdefault(tdir.name, cols)
            if prev != cols:
                problems.append(f"{tag}: schema disagreement for {tdir.name}: "
                                f"{prev} vs {cols} at {tdir}")
            storage = tdir
            cur = tdir / "CURRENT"
            if cur.exists():
                gen = cur.read_text(errors="replace").strip()
                if gen:
                    storage = tdir / gen
                    if not storage.is_dir():
                        problems.append(f"{tag}: CURRENT points at missing gen {gen} in {tdir}")
                        continue
            counts = {}
            missing = []
            for nm, ty in cols:
                f = storage / nm
                if not f.exists():
                    missing.append(nm)
                    counts[nm] = None
                    continue
                w = WIDTHS.get(ty, 8)
                size = f.stat().st_size
                if size % w != 0 and strict:
                    problems.append(f"{tag}: {tdir.name}/{nm} size {size} not multiple of {w}")
                counts[nm] = size // w
                if ty == "symbol" and size > 0:
                    raw = f.read_bytes()
                    whole = len(raw) - (len(raw) % 4)
                    mx = -1
                    for off in range(0, whole, 4):
                        v = int.from_bytes(raw[off:off + 4], "little")
                        if v != 0xFFFFFFFF and v > mx:
                            mx = v
                    if mx >= n_syms:
                        msg = (f"{tag}: {tdir.name}/{nm} references symbol idx {mx} "
                               f"but dictionary has {n_syms} lines")
                        if strict:
                            problems.append(msg)
                        else:
                            warn(msg + " (pre-recovery; replay must heal)")
            present = [c for c in counts.values() if c is not None]
            if missing and any(c > 0 for c in counts.values() if c):
                problems.append(f"{tag}: {tdir.name} missing column files {missing} "
                                f"beside nonempty columns")
            elif missing:
                # all present columns empty: interrupted creation, the
                # shape recovery treats as an empty partition.
                warn(f"{tag}: {tdir.name} missing column files {missing} "
                     f"beside all-empty columns (torn create)")
            if present and len(set(present)) > 1:
                msg = f"{tag}: {tdir.name} column row counts disagree: {counts}"
                if strict:
                    problems.append(msg)
                else:
                    warn(msg + " (pre-recovery torn append)")
    for p in problems:
        fail(p)
    return problems


# ---------------------------------------------------------------------------
# Ingest driver: deterministic batches alternating trades / single_day.
# ---------------------------------------------------------------------------

class Ingest(threading.Thread):
    def __init__(self, port_fn, stop_at_total):
        super().__init__(daemon=True)
        self.port_fn = port_fn
        self.next = {"trades": 0, "single_day": 0}
        self.acked = {"trades": 0, "single_day": 0}
        self.stop_at_batch = stop_at_total  # in batches (each table gets half)
        self.batches_done = 0
        self.error = None
        self.halt = False

    def run(self):
        c = None
        cur_port = None
        while self.batches_done < self.stop_at_batch and not self.halt:
            table = "trades" if self.batches_done % 2 == 0 else "single_day"
            fn = trades_row if table == "trades" else single_row
            lo = self.next[table]
            hi = lo + BATCH
            try:
                port = self.port_fn()
                if c is None or c.closed or port != cur_port:
                    if c is not None and not c.closed:
                        c.close()
                    c = conn(port)
                    cur_port = port
                c.execute(batch_sql(table, fn, lo, hi))
                self.next[table] = hi
                self.acked[table] = hi
                self.batches_done += 1
            except Exception as e:
                self.error = repr(e)
                self.halt = True
        try:
            if c is not None and not c.closed:
                c.close()
        except Exception:
            pass


def check_table(port, table, prefix, acked_min, tag, sym_check=False):
    """Settled count must be >= acked_min, a batch multiple, exact prefix."""
    n = sql(port, f"SELECT count(*) FROM {table}")[0][0]
    if n < acked_min:
        fail(f"{tag}: {table} LOST ACKED WRITES count={n} < acked={acked_min}")
        return n
    if n % BATCH != 0:
        fail(f"{tag}: {table} PARTIAL STATEMENT VISIBLE count={n} not multiple of {BATCH}")
        return n
    prefix.ensure(n)
    got = sql(port, f"SELECT sum(px), sum(qty) FROM {table}")[0]
    exp_px, exp_qty = prefix.px[n], prefix.qty[n]
    if got[0] is None or abs(got[0] - exp_px) > 1e-6 * max(1.0, abs(exp_px)) or got[1] != exp_qty:
        fail(f"{tag}: {table} PREFIX MISMATCH at n={n}: got sum(px)={got[0]} sum(qty)={got[1]} "
             f"expected ({exp_px}, {exp_qty})")
        return n
    if sym_check:
        got_syms = {r[0]: r[1] for r in sql(port, f"SELECT sym, count(*) FROM {table} GROUP BY sym")}
        exp_syms = prefix.symcounts[n]
        if got_syms != exp_syms:
            only_got = {k: got_syms[k] for k in got_syms.keys() - exp_syms.keys()}
            only_exp = {k: exp_syms[k] for k in exp_syms.keys() - got_syms.keys()}
            diff = {k: (got_syms[k], exp_syms[k]) for k in got_syms.keys() & exp_syms.keys()
                    if got_syms[k] != exp_syms[k]}
            fail(f"{tag}: {table} SYMBOL MISMATCH at n={n}: extra={dict(list(only_got.items())[:5])} "
                 f"missing={dict(list(only_exp.items())[:5])} diff={dict(list(diff.items())[:5])}")
    return n


# ---------------------------------------------------------------------------
# DDL churn thread (victim OR REPLACE + scratch create/drop).
# ---------------------------------------------------------------------------

VICTIM_A = "CREATE OR REPLACE TABLE victim (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
VICTIM_B = ("CREATE OR REPLACE TABLE victim (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
            "note SYMBOL)")
SCRATCH_CREATE = "CREATE TABLE scratch (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"


class DdlChurn(threading.Thread):
    """Loops victim OR-REPLACE+insert and scratch create+insert+drop.
    Tracks acked state; `inflight` names the op in progress at kill."""

    def __init__(self, port):
        super().__init__(daemon=True)
        self.port = port
        self.halt = False
        self.error = None
        # acked victim state: (schema 'A'|'B', rows acked in that gen)
        self.victim_gen = 0          # increments on each acked OR REPLACE
        self.victim_schema = "A"     # schema of victim_gen when acked
        self.victim_rows = 0
        self.victim_inflight = None  # 'replace' | 'insert'
        # acked scratch state: None (absent) or rows acked since create
        self.scratch_rows = None
        self.scratch_inflight = None  # 'create' | 'insert' | 'drop'
        self.cycles = 0

    def _victim_insert_sql(self, gen, lo, hi, wide):
        vals = []
        for i in range(lo, hi):
            ts = (BASE + datetime.timedelta(seconds=i * 60)).strftime("%Y-%m-%d %H:%M:%S")
            if wide:
                vals.append(f"('{ts}','VSYM{gen}_{i}',{i}.0,1,'NOTE{gen}')")
            else:
                vals.append(f"('{ts}','VSYM{gen}_{i}',{i}.0,1)")
        return "INSERT INTO victim VALUES " + ",".join(vals)

    def run(self):
        try:
            c = conn(self.port)
        except Exception as e:
            self.error = repr(e)
            return
        vb = 25
        # Reset to a known acked state (a previous cycle's kill may have
        # left scratch present / victim mid-generation).
        try:
            c.execute("DROP TABLE IF EXISTS scratch")
            self.scratch_rows = None
            c.execute(VICTIM_A)
            self.victim_gen = 1
            self.victim_schema = "A"
            self.victim_rows = 0
            self.victim_inflight = "insert"
        except Exception as e:
            self.error = repr(e)
            self.halt = True
            return
        while not self.halt:
            try:
                # --- victim: OR REPLACE (alternating schema), then 2 batches
                self.victim_inflight = "replace"
                nxt_schema = "B" if self.victim_schema == "A" else "A"
                c.execute(VICTIM_B if nxt_schema == "B" else VICTIM_A)
                self.victim_gen += 1
                self.victim_schema = nxt_schema
                self.victim_rows = 0
                self.victim_inflight = "insert"
                for _ in range(2):
                    c.execute(self._victim_insert_sql(
                        self.victim_gen, self.victim_rows, self.victim_rows + vb,
                        nxt_schema == "B"))
                    self.victim_rows += vb
                # --- scratch: create, 1 batch, drop
                self.scratch_inflight = "create"
                c.execute(SCRATCH_CREATE)
                self.scratch_rows = 0
                self.scratch_inflight = "insert"
                ts = "2026-01-01 00:00:00"
                c.execute("INSERT INTO scratch VALUES " +
                          ",".join(f"('{ts}','SCR{i}',{i}.0,1)" for i in range(vb)))
                self.scratch_rows = vb
                self.scratch_inflight = "drop"
                c.execute("DROP TABLE scratch")
                self.scratch_rows = None
                self.scratch_inflight = None
                self.cycles += 1
            except Exception as e:
                self.error = repr(e)
                self.halt = True
        try:
            c.close()
        except Exception:
            pass


def check_ddl(port, churn, tag):
    # victim: must ALWAYS exist (OR REPLACE atomicity), one coherent schema.
    cols = table_columns(port, "victim")
    if cols is None:
        fail(f"{tag}: victim table MISSING after crash (OR REPLACE left no table); "
             f"acked gen={churn.victim_gen} schema={churn.victim_schema} "
             f"rows={churn.victim_rows} inflight={churn.victim_inflight}")
    else:
        schema = "B" if "note" in cols else "A"
        n = sql(port, "SELECT count(*) FROM victim")[0][0]
        if n % 25 != 0:
            fail(f"{tag}: victim PARTIAL BATCH count={n}")
        got = sql(port, "SELECT sum(px), sum(qty) FROM victim")[0]
        # px within a generation is 0..n-1 by construction.
        exp_px = n * (n - 1) / 2.0
        if schema == churn.victim_schema:
            if n < churn.victim_rows:
                fail(f"{tag}: victim LOST ACKED rows count={n} < acked={churn.victim_rows} "
                     f"(gen={churn.victim_gen} schema={schema})")
        else:
            # In-flight OR REPLACE committed but was not acked: the new
            # generation can only hold batches acked after it. The churn
            # thread acks the replace before inserting, so a schema flip
            # with rows>0 is only possible if the replace ack was lost in
            # flight *and* following inserts were acked under our model of
            # the old gen — impossible since inserts would fail schema
            # mismatch... unless lost-ack insert landed in new gen. Bound:
            # count must still be a clean prefix of the new gen.
            if churn.victim_inflight == "insert" and n > churn.victim_rows + 50:
                warn(f"{tag}: victim schema flipped to {schema} with count={n}; "
                     f"acked(old gen)={churn.victim_rows} inflight={churn.victim_inflight}")
        if got[0] is None and n == 0:
            pass
        elif got[0] is None or abs(got[0] - exp_px) > 1e-9 or got[1] != n:
            fail(f"{tag}: victim PREFIX MISMATCH schema={schema} n={n} got={got} "
                 f"expected px_sum={exp_px} qty_sum={n}")
    # scratch: absent or present-with-prefix; acked-state constraints.
    cols = table_columns(port, "scratch")
    if churn.scratch_rows is not None and cols is not None and churn.scratch_inflight != "drop":
        n = sql(port, "SELECT count(*) FROM scratch")[0][0]
        if n < churn.scratch_rows:
            fail(f"{tag}: scratch LOST ACKED count={n} < acked={churn.scratch_rows}")
        if n % 25 != 0:
            fail(f"{tag}: scratch PARTIAL BATCH count={n}")
    if churn.scratch_rows is not None and cols is None and churn.scratch_inflight == "insert":
        fail(f"{tag}: scratch vanished though acked present and inflight was insert "
             f"(acked rows={churn.scratch_rows})")
    if cols is not None:
        n = sql(port, "SELECT count(*) FROM scratch")[0][0]
        if n % 25 != 0:
            fail(f"{tag}: scratch PARTIAL BATCH count={n}")


# ---------------------------------------------------------------------------
# Shared scenario pieces (driven per-mode by the mode runners below).
# ---------------------------------------------------------------------------

SCHEMAS = [
    "CREATE TABLE IF NOT EXISTS trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    "CREATE TABLE IF NOT EXISTS single_day (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    "CREATE TABLE IF NOT EXISTS ct (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
]


def setup_tables(port):
    for s in SCHEMAS:
        sql(port, s)


def sealed_insert(port, lo, hi):
    with conn(port) as c:
        c.execute(batch_sql("ct", ct_row, lo, hi))


def check_ct(port, acked_min, tag):
    n = sql(port, "SELECT count(*) FROM ct")[0][0]
    if n < acked_min:
        fail(f"{tag}: ct LOST ACKED count={n} < acked={acked_min}")
        return n
    CT_P.ensure(n)
    got = sql(port, "SELECT sum(px), sum(qty) FROM ct")[0]
    if n and (got[0] is None or abs(got[0] - CT_P.px[n]) > 1e-6 * max(1.0, CT_P.px[n])
              or got[1] != CT_P.qty[n]):
        fail(f"{tag}: ct PREFIX MISMATCH n={n} got={got} expected=({CT_P.px[n]}, {CT_P.qty[n]})")
    return n


def files_digest(base, tables=("trades", "single_day")):
    out = {}
    base = pathlib.Path(base)
    sym = base / "sym"
    if sym.exists():
        out["sym"] = hashlib.sha256(sym.read_bytes()).hexdigest()
    for p in sorted(base.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(base).as_posix()
        parts = rel.split("/")
        if len(parts) < 2 or parts[1] not in tables:
            continue
        if parts[0] == "wal" or rel.endswith((".attrs", ".gidx", ".closed")):
            continue
        if "/." in rel or rel.startswith("."):
            continue
        out[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


def compare_dirs(a, b, tag):
    da, db = files_digest(a), files_digest(b)
    only_a = sorted(set(da) - set(db))
    only_b = sorted(set(db) - set(da))
    diff = sorted(k for k in da if k in db and da[k] != db[k])
    if only_a or only_b or diff:
        fail(f"{tag}: data dirs differ: only-a={only_a[:4]} only-b={only_b[:4]} diff={diff[:4]}")
    else:
        print(f"  byte-compare OK ({len(da)} files)", flush=True)


# ---------------------------------------------------------------------------
# Standalone mode
# ---------------------------------------------------------------------------

def run_standalone(args):
    work = pathlib.Path(args.work) / "standalone"
    work.mkdir(parents=True, exist_ok=True)
    node = Node("solo", work)
    node.start(args.bin, ["--role", "standalone", "--wal-sync", args.wal_sync,
                          "--repl-listen", "off"])
    try:
        setup_tables(node.pg)
        # baseline
        ing = Ingest(lambda: node.pg, 20)
        ing.start(); ing.join(timeout=180)
        assert ing.error is None, ing.error
        for t in ("trades", "single_day"):
            check_table(node.pg, t, TRADES_P if t == "trades" else SINGLE_P,
                        ing.acked[t], "standalone-baseline", sym_check=True)
        acked = dict(ing.acked)
        nxt = dict(ing.next)
        ct_acked = 0
        # seed ct with a modest body (seal cycles add more)
        sealed_insert(node.pg, 0, 20000)
        ct_acked = 20000

        for cyc in range(args.cycles):
            tag = f"standalone-cycle{cyc}(seed={args.seed})"
            print(f"[{tag}] ingest + DDL churn, kill at random", flush=True)
            ing = Ingest(lambda: node.pg, 10**9)
            ing.next.update(nxt)
            ing.acked.update(acked)
            ing.batches_done = 0
            churn = DdlChurn(node.pg)
            ing.start(); churn.start()
            time.sleep(self_rng(args, cyc).uniform(0.15, 1.1))
            node.kill9(tag)
            ing.halt = True; churn.halt = True
            ing.join(timeout=30); churn.join(timeout=30)
            if ing.is_alive() or churn.is_alive():
                fail(f"{tag}: ingest/churn thread stuck after kill (ing_alive={ing.is_alive()} churn_alive={churn.is_alive()})")
            acked = dict(ing.acked); nxt = dict(ing.next)
            audit_dir(node.dir, strict=False, tag=tag + "-pre-restart")
            node.start(args.bin, ["--role", "standalone", "--wal-sync", args.wal_sync,
                                  "--repl-listen", "off"])
            # DDL tables must be coherent again.
            try:
                check_ddl(node.pg, churn, tag)
            except SystemExit:
                raise
            except Exception as e:
                fail(f"{tag}: check_ddl raised {e!r}")
            # settle: nothing else writes; counts must satisfy promises.
            for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
                check_table(node.pg, t, pfx, acked[t], tag, sym_check=(cyc == args.cycles - 1))
            check_ct(node.pg, ct_acked, tag)
            audit_dir(node.dir, strict=True, tag=tag + "-post-restart")
            # resume a little, acked must advance cleanly
            ing2 = Ingest(lambda: node.pg, 6)
            ing2.next.update(nxt); ing2.acked.update(acked)
            # re-sync next from settled counts (unknown in-flight may have landed)
            for t in ("trades", "single_day"):
                n = sql(node.pg, f"SELECT count(*) FROM {t}")[0][0]
                ing2.next[t] = n; ing2.acked[t] = n
            ing2.start(); ing2.join(timeout=120)
            if ing2.error:
                fail(f"{tag}: resume ingest failed: {ing2.error}")
            acked = dict(ing2.acked); nxt = dict(ing2.next)

        # --- seal kill cycles: grow ct, SEAL in a thread, kill mid-seal
        for cyc in range(args.seal_cycles):
            tag = f"standalone-seal{cyc}(seed={args.seed})"
            chunk = 60000
            sealed_insert(node.pg, ct_acked, ct_acked + chunk)
            ct_acked += chunk
            print(f"[{tag}] ct={ct_acked} rows; SEAL TABLE + random kill", flush=True)
            res = {}

            def do_seal():
                try:
                    with conn(node.pg) as c:
                        c.execute("SEAL TABLE ct")
                    res["ok"] = True
                except Exception as e:
                    res["err"] = repr(e)

            th = threading.Thread(target=do_seal, daemon=True)
            th.start()
            time.sleep(self_rng(args, 100 + cyc).uniform(0.0, 0.12))
            node.kill9(tag)
            th.join(timeout=30)
            audit_dir(node.dir, strict=False, tag=tag + "-pre-restart")
            node.start(args.bin, ["--role", "standalone", "--wal-sync", args.wal_sync,
                                  "--repl-listen", "off"])
            check_ct(node.pg, ct_acked, tag)
            for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
                check_table(node.pg, t, pfx, acked[t], tag)
            audit_dir(node.dir, strict=True, tag=tag + "-post-restart")
            # seal must be completable now, and logical data unchanged
            sql(node.pg, "SEAL TABLE ct")
            check_ct(node.pg, ct_acked, tag + "-reseal")
            # post-seal tail appends must work
            sealed_insert(node.pg, ct_acked, ct_acked + 5000)
            ct_acked += 5000
            check_ct(node.pg, ct_acked, tag + "-tail")
        print(f"standalone done: trades acked={acked['trades']} single acked={acked['single_day']} ct={ct_acked}", flush=True)
    finally:
        node.kill9("cleanup")


def self_rng(args, salt):
    return random.Random(args.seed * 100000 + salt)


# ---------------------------------------------------------------------------
# Manual replication mode
# ---------------------------------------------------------------------------

def admin(exe, addr, sec, op, arg=""):
    cmd = [exe, "admin", "--addr", addr, op, "--cluster-secret-file", str(sec)]
    if arg:
        cmd.insert(4, arg)
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    return out


def admin_status(exe, addr, sec):
    out = admin(exe, addr, sec, "status")
    rows = {}
    for line in out.stdout.splitlines():
        if "=" in line:
            k, _, v = line.partition("=")
            rows[k.strip()] = v.strip()
    return rows


def run_manual(args):
    work = pathlib.Path(args.work) / "manual"
    work.mkdir(parents=True, exist_ok=True)
    sec = work / "secret.txt"
    sec.write_text("crash-torture-manual-secret")
    leader = Node("leader", work)
    replica = Node("replica", work)
    ack_mode = args.ack_mode  # local | replicas=1

    def leader_args():
        return ["--role", "leader", "--repl-listen", f"127.0.0.1:{leader.repl}",
                "--cluster-secret-file", str(sec), "--wal-sync", "batch",
                "--ack-mode", ack_mode, "--ack-timeout-ms", "10000"]

    def replica_args(follow_node):
        return ["--role", "replica", "--repl-listen", f"127.0.0.1:{replica.repl}",
                "--follow", f"127.0.0.1:{follow_node.repl}",
                "--cluster-secret-file", str(sec), "--wal-sync", "batch"]

    leader.start(args.bin, leader_args())
    replica.start(args.bin, replica_args(leader))
    acked = {"trades": 0, "single_day": 0}
    nxt = dict(acked)
    ct_acked = 0
    current_leader = leader
    try:
        # wait for replica to be streaming (needed for replicas=1)
        deadline = time.time() + 60
        while time.time() < deadline:
            st = admin_status(args.bin, f"127.0.0.1:{leader.repl}", sec)
            if int(st.get("replica_count", "0")) >= 1:
                break
            time.sleep(0.3)
        setup_tables(leader.pg)
        ing = Ingest(lambda: leader.pg, 20)
        ing.start(); ing.join(timeout=180)
        if ing.error:
            fail(f"manual-baseline: ingest error {ing.error}")
        acked, nxt = dict(ing.acked), dict(ing.next)
        deadline = time.time() + 90
        while time.time() < deadline:
            if sql(replica.pg, "SELECT count(*) FROM trades")[0][0] == acked["trades"]:
                break
            time.sleep(0.5)
        sealed_insert(leader.pg, 0, 20000)
        ct_acked = 20000
        # let replica catch the ct rows too
        while sql(replica.pg, "SELECT count(*) FROM ct")[0][0] != ct_acked and time.time() < deadline + 90:
            time.sleep(0.5)

        for cyc in range(args.cycles):
            tag = f"manual-cycle{cyc}(seed={args.seed},ack={ack_mode})"
            victim = self_rng(args, cyc).choice(["leader", "replica"])
            print(f"[{tag}] ingest; kill {victim} mid-ingest", flush=True)
            ing = Ingest(lambda: current_leader.pg, 10**9)
            ing.next.update(nxt); ing.acked.update(acked); ing.batches_done = 0
            churn = DdlChurn(current_leader.pg)
            ing.start(); churn.start()
            time.sleep(self_rng(args, 200 + cyc).uniform(0.15, 1.0))
            (leader if victim == "leader" else replica).kill9(tag)
            ing.halt = True; churn.halt = True
            ing.join(timeout=60); churn.join(timeout=60)
            acked = dict(ing.acked); nxt = dict(ing.next)
            if victim == "replica":
                audit_dir(replica.dir, strict=False, tag=tag + "-replica-pre")
                replica.start(args.bin, replica_args(current_leader))
                try:
                    check_ddl(current_leader.pg, churn, tag)
                except Exception as e:
                    fail(f"{tag}: check_ddl raised {e!r}")
                # leader authoritative: acked promise lives there
                for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
                    n = check_table(current_leader.pg, t, pfx, acked[t], tag)
                    nxt[t] = n; acked[t] = n
                # resume on leader while replica catches up
                ing2 = Ingest(lambda: current_leader.pg, 6)
                ing2.next.update(nxt); ing2.acked.update(acked)
                ing2.start(); ing2.join(timeout=120)
                if ing2.error:
                    fail(f"{tag}: resume failed {ing2.error}")
                acked, nxt = dict(ing2.acked), dict(ing2.next)
                wait_converge_manual(leader, replica, acked, tag)
            else:
                audit_dir(leader.dir, strict=False, tag=tag + "-leader-pre")
                leader.start(args.bin, leader_args())
                try:
                    check_ddl(leader.pg, churn, tag)
                except Exception as e:
                    fail(f"{tag}: check_ddl raised {e!r}")
                for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
                    n = check_table(leader.pg, t, pfx, acked[t], tag, sym_check=True)
                    nxt[t] = n; acked[t] = n
                check_ct(leader.pg, ct_acked, tag)
                ing2 = Ingest(lambda: leader.pg, 6)
                ing2.next.update(nxt); ing2.acked.update(acked)
                ing2.start(); ing2.join(timeout=120)
                if ing2.error:
                    fail(f"{tag}: resume failed {ing2.error}")
                acked, nxt = dict(ing2.acked), dict(ing2.next)
                wait_converge_manual(leader, replica, acked, tag)

        if args.manual_failover:
            tag = f"manual-failover(seed={args.seed})"
            print(f"[{tag}] kill leader, promote replica", flush=True)
            ing = Ingest(lambda: leader.pg, 10**9)
            ing.next.update(nxt); ing.acked.update(acked); ing.batches_done = 0
            ing.start()
            time.sleep(self_rng(args, 999).uniform(0.2, 0.8))
            leader.kill9(tag)
            ing.halt = True
            ing.join(timeout=60)
            acked = dict(ing.acked); nxt = dict(ing.next)
            st = admin_status(args.bin, f"127.0.0.1:{replica.repl}", sec)
            print(f"  replica status before promote: {st}", flush=True)
            out = admin(args.bin, f"127.0.0.1:{replica.repl}", sec, "promote")
            if out.returncode != 0 or "promoted" not in out.stdout:
                fail(f"{tag}: promote failed rc={out.returncode} out={out.stdout!r} err={out.stderr!r}")
            else:
                # Acked-promise after failover holds only under
                # replicas=1; under local ack the promoted replica may
                # legitimately lag acked writes (documented semantics).
                fo_min = acked if ack_mode.startswith("replicas") else {"trades": 0, "single_day": 0}
                for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
                    n = check_table(replica.pg, t, pfx, fo_min[t], tag, sym_check=True)
                    nxt[t] = n; acked[t] = n
                check_ct(replica.pg, ct_acked, tag)
                # old leader rejoins as replica of the new leader
                leader.start(args.bin, ["--role", "replica",
                                        "--repl-listen", f"127.0.0.1:{leader.repl}",
                                        "--follow", f"127.0.0.1:{replica.repl}",
                                        "--cluster-secret-file", str(sec),
                                        "--wal-sync", "batch"])
                ing2 = Ingest(lambda: replica.pg, 8)
                ing2.next.update(nxt); ing2.acked.update(acked)
                ing2.start(); ing2.join(timeout=120)
                if ing2.error:
                    fail(f"{tag}: resume on new leader failed {ing2.error}")
                acked, nxt = dict(ing2.acked), dict(ing2.next)
                wait_converge_manual(replica, leader, acked, tag)
                compare_dirs(replica.dir, leader.dir, tag)
                current_leader = replica
                leader, replica = replica, leader  # names now swapped roles; keep refs sane
        # quiesced strict audit of both dirs (idle kill: complete files)
        leader.kill9("manual-auditstop")
        replica.kill9("manual-auditstop")
        time.sleep(0.5)
        audit_dir(leader.dir, strict=True, tag="manual-final-leader")
        audit_dir(replica.dir, strict=True, tag="manual-final-replica")
        print(f"manual done: acked={acked} ct={ct_acked}", flush=True)
    finally:
        leader.kill9("cleanup")
        replica.kill9("cleanup")


def wait_converge_manual(a, b, acked, tag, timeout=120):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            ca = sql(a.pg, "SELECT count(*) FROM trades")[0][0]
            cb = sql(b.pg, "SELECT count(*) FROM trades")[0][0]
            last = (ca, cb)
            if ca == cb == acked["trades"]:
                return
        except Exception as e:
            last = repr(e)
        time.sleep(0.5)
    fail(f"{tag}: nodes did not converge: last={last} expected trades={acked['trades']}")


# ---------------------------------------------------------------------------
# Raft mode (3 nodes, direct leader writes)
# ---------------------------------------------------------------------------

def run_raft(args):
    work = pathlib.Path(args.work) / "raft"
    work.mkdir(parents=True, exist_ok=True)
    sec = work / "secret.txt"
    sec.write_text("crash-torture-raft-secret")
    # Node names double as --node-id, which in raft mode must equal
    # the numeric --raft-id, so name the nodes "1"/"2"/"3".
    nodes = {i: Node(str(i), work) for i in (1, 2, 3)}

    def raft_args(nid):
        a = ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{nodes[nid].repl}",
             "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
             "--raft-read-mode", "readindex", "--cluster-secret-file", str(sec),
             "--wal-sync", "batch"]
        for pid in (1, 2, 3):
            a += ["--raft-peer", f"{pid}=127.0.0.1:{nodes[pid].pg}@127.0.0.1:{nodes[pid].repl}"]
        return a

    def leader_id(exclude=()):
        for nid, nd in nodes.items():
            if nid in exclude or not nd.alive():
                continue
            try:
                st = admin_status(args.bin, f"127.0.0.1:{nd.repl}", sec)
            except Exception:
                continue
            if st.get("raft_state") == "leader":
                return nid
        return None

    def wait_leader(timeout=60, exclude=()):
        deadline = time.time() + timeout
        while time.time() < deadline:
            lid = leader_id(exclude)
            if lid is not None:
                return lid
            time.sleep(0.3)
        raise SystemExit(f"raft: no leader within {timeout}s exclude={exclude}")

    def settle(lid, acked_min, tag):
        """Wait for the linearizable count to stabilise; verify promises."""
        deadline = time.time() + 90
        best = -1
        stable_since = None
        t0 = time.time()
        while time.time() < deadline:
            try:
                n = sql(nodes[lid].pg, "SELECT count(*) FROM trades")[0][0]
            except Exception:
                n = -1
            if n > best:
                best = n
                stable_since = time.time()
            if stable_since and time.time() - stable_since >= 1.5 and time.time() - t0 >= 5 and best >= 0:
                break
            time.sleep(0.4)
        return best

    acked = {"trades": 0, "single_day": 0}
    nxt = dict(acked)
    try:
        for nid, nd in nodes.items():
            nd.start(args.bin, raft_args(nid))
        lid = wait_leader()
        setup_tables(nodes[lid].pg)
        ing = Ingest(lambda: nodes[wait_leader()].pg, 20)
        ing.start(); ing.join(timeout=180)
        if ing.error:
            fail(f"raft-baseline: {ing.error}")
        acked, nxt = dict(ing.acked), dict(ing.next)
        lid = wait_leader()
        best = settle(lid, acked["trades"], "raft-baseline")
        if best != acked["trades"]:
            warn(f"raft-baseline: settled {best} != acked {acked['trades']}")
        ct_acked = 0

        for cyc in range(args.cycles):
            tag = f"raft-cycle{cyc}(seed={args.seed})"
            lid = wait_leader()
            victim = self_rng(args, 300 + cyc).choice([lid, self_rng(args, 301 + cyc).choice([1, 2, 3])])
            print(f"[{tag}] leader=node{lid}; kill node{victim} mid-ingest", flush=True)
            ing = Ingest(lambda: nodes[lid].pg, 10**9)
            ing.next.update(nxt); ing.acked.update(acked); ing.batches_done = 0
            ing.start()
            time.sleep(self_rng(args, 302 + cyc).uniform(0.15, 1.0))
            nodes[victim].kill9(tag)
            ing.halt = True
            ing.join(timeout=90)
            acked = dict(ing.acked); nxt = dict(ing.next)
            audit_dir(nodes[victim].dir, strict=False, tag=tag + f"-node{victim}-pre")
            nodes[victim].start(args.bin, raft_args(victim))
            lid = wait_leader()
            best = settle(lid, acked["trades"], tag)
            for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
                n = check_table(nodes[lid].pg, t, pfx, acked[t], tag, sym_check=True)
                nxt[t] = n; acked[t] = n
            # resume through the (possibly new) leader
            lid = wait_leader()
            ing2 = Ingest(lambda: nodes[lid].pg, 6)
            ing2.next.update(nxt); ing2.acked.update(acked)
            ing2.start(); ing2.join(timeout=180)
            if ing2.error:
                fail(f"{tag}: resume failed {ing2.error}")
            acked, nxt = dict(ing2.acked), dict(ing2.next)
            # (strict audit deferred to the quiesced end-of-mode pass:
            # the victim may still be applying streamed entries here.)

        # full-cluster kill + cold restart
        tag = f"raft-fullkill(seed={args.seed})"
        lid = wait_leader()
        ing = Ingest(lambda: nodes[lid].pg, 8)
        ing.next.update(nxt); ing.acked.update(acked)
        ing.start(); ing.join(timeout=180)
        if ing.error:
            fail(f"{tag}: pre-kill ingest {ing.error}")
        acked, nxt = dict(ing.acked), dict(ing.next)
        for nid in (1, 2, 3):
            nodes[nid].kill9(tag)
        time.sleep(1.0)
        for nid, nd in nodes.items():
            nd.start(args.bin, raft_args(nid))
        lid = wait_leader()
        settled = settle(lid, acked["trades"], tag)
        for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
            n = check_table(nodes[lid].pg, t, pfx, acked[t], tag, sym_check=True)
            nxt[t] = n; acked[t] = n
        ing2 = Ingest(lambda: nodes[lid].pg, 6)
        ing2.next.update(nxt); ing2.acked.update(acked)
        ing2.start(); ing2.join(timeout=180)
        if ing2.error:
            fail(f"{tag}: resume failed {ing2.error}")
        acked, nxt = dict(ing2.acked), dict(ing2.next)
        # all nodes converge to acked trades count
        deadline = time.time() + 120
        ok = False
        while time.time() < deadline:
            try:
                counts = [sql(nodes[i].pg, "SELECT count(*) FROM trades")[0][0] for i in (1, 2, 3)]
                if all(c == acked["trades"] for c in counts):
                    ok = True
                    break
            except Exception:
                pass
            time.sleep(0.5)
        if not ok:
            fail(f"{tag}: nodes did not converge to {acked['trades']}")
        # quiesced strict audit: stop all nodes (no writers active), then
        # every data dir must satisfy the strict dictionary/column checks
        # (recovery at next open would truncate a torn tail, but an idle
        # kill leaves complete files).
        for nid, nd in nodes.items():
            nd.kill9(tag + "-auditstop")
        time.sleep(0.5)
        for nid, nd in nodes.items():
            audit_dir(nd.dir, strict=True, tag=f"raft-final-node{nid}")
        print(f"raft done: acked={acked}", flush=True)
    finally:
        for nd in nodes.values():
            nd.kill9("cleanup")


# ---------------------------------------------------------------------------
# Disk-full mode (standalone + RLIMIT_FSIZE)
# ---------------------------------------------------------------------------

def run_diskfull(args):
    work = pathlib.Path(args.work) / "diskfull"
    work.mkdir(parents=True, exist_ok=True)
    node = Node("solo-fs", work)
    node.rlimit_blocks = args.rlimit_blocks
    acked = {"trades": 0, "single_day": 0}
    nxt = dict(acked)
    try:
        node.start(args.bin, ["--role", "standalone", "--wal-sync", "batch",
                              "--repl-listen", "off"])
        setup_tables(node.pg)
        ing = Ingest(lambda: node.pg, 10**9)
        ing.start()
        deadline = time.time() + args.diskfull_timeout
        # ingest until the limit bites (error, death, or timeout)
        while time.time() < deadline:
            if ing.error or not node.alive():
                break
            if ing.batches_done > 200000:
                break
            time.sleep(0.2)
        ing.join(timeout=30)
        stuck = ing.is_alive()
        acked, nxt = dict(ing.acked), dict(ing.next)
        print(f"diskfull: batches_done={ing.batches_done} acked={acked} err={ing.error} "
              f"alive={node.alive()} rc={node.proc.returncode if node.proc else None} stuck={stuck}",
              flush=True)
        if stuck:
            fail("diskfull: ingest thread stuck (hung) after hitting RLIMIT_FSIZE")
        if ing.batches_done < 50:
            fail(f"diskfull: limit never engaged usefully (only {ing.batches_done} batches); "
                 f"raise --rlimit-blocks or check the limit is applied")
        if node.alive():
            node.kill9("diskfull-after-error")
        audit_dir(node.dir, strict=False, tag="diskfull-pre-restart")
        # restart WITHOUT the limit
        node.rlimit_blocks = None
        node.start(args.bin, ["--role", "standalone", "--wal-sync", "batch",
                              "--repl-listen", "off"])
        for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
            n = check_table(node.pg, t, pfx, acked[t], "diskfull-restart", sym_check=True)
            nxt[t] = n; acked[t] = n
        audit_dir(node.dir, strict=True, tag="diskfull-post-restart")
        ing2 = Ingest(lambda: node.pg, 10)
        ing2.next.update(nxt); ing2.acked.update(acked)
        ing2.start(); ing2.join(timeout=120)
        if ing2.error:
            fail(f"diskfull: resume after limit removal failed: {ing2.error}")
        else:
            acked, nxt = dict(ing2.acked), dict(ing2.next)
            for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
                check_table(node.pg, t, pfx, acked[t], "diskfull-resumed", sym_check=True)
        # second episode: limit again on the grown directory, then recover
        node.kill9("diskfull-ep2-kill")
        # raise the limit just above current WAL segment size so the bite
        # comes quickly but after some successful writes
        wal_dir = node.dir / "wal"
        seg = max([p.stat().st_size for p in wal_dir.glob("*.seg")], default=0)
        node.rlimit_blocks = (seg // 1024) + 512
        print(f"diskfull ep2: rlimit={node.rlimit_blocks} blocks (seg={seg} bytes)", flush=True)
        node.start(args.bin, ["--role", "standalone", "--wal-sync", "batch",
                              "--repl-listen", "off"])
        ing3 = Ingest(lambda: node.pg, 10**9)
        ing3.next.update(nxt); ing3.acked.update(acked)
        ing3.start()
        deadline = time.time() + 120
        while time.time() < deadline and not ing3.error and node.alive():
            time.sleep(0.2)
        ing3.join(timeout=30)
        if ing3.is_alive():
            fail("diskfull ep2: ingest stuck after hitting RLIMIT_FSIZE")
        acked2, nxt2 = dict(ing3.acked), dict(ing3.next)
        print(f"diskfull ep2: acked={acked2} err={ing3.error} alive={node.alive()}", flush=True)
        if node.alive():
            node.kill9("diskfull-ep2-after-error")
        audit_dir(node.dir, strict=False, tag="diskfull-ep2-pre-restart")
        node.rlimit_blocks = None
        node.start(args.bin, ["--role", "standalone", "--wal-sync", "batch",
                              "--repl-listen", "off"])
        for t, pfx in (("trades", TRADES_P), ("single_day", SINGLE_P)):
            n = check_table(node.pg, t, pfx, acked2[t], "diskfull-ep2-restart", sym_check=True)
            nxt2[t] = n
        audit_dir(node.dir, strict=True, tag="diskfull-ep2-post-restart")
        print(f"diskfull done: final acked={acked2}", flush=True)
    finally:
        node.kill9("cleanup")


def main():
    ap = argparse.ArgumentParser(description="crash-consistency torture harness")
    ap.add_argument("--mode", choices=["standalone", "manual", "raft", "diskfull", "all"],
                    default="all")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--cycles", type=int, default=5)
    ap.add_argument("--seal-cycles", type=int, default=3)
    ap.add_argument("--wal-sync", choices=["batch", "always", "none"], default="batch")
    ap.add_argument("--ack-mode", choices=["local", "replicas=1"], default="replicas=1")
    ap.add_argument("--manual-failover", action="store_true", default=True)
    ap.add_argument("--no-manual-failover", dest="manual_failover", action="store_false")
    ap.add_argument("--rlimit-blocks", type=int, default=8192,
                    help="RLIMIT_FSIZE in 1K blocks for diskfull episode 1 (default 8MiB)")
    ap.add_argument("--diskfull-timeout", type=int, default=240)
    ap.add_argument("--work", default=str(pathlib.Path(__file__).parent / "work_crash"))
    ap.add_argument("--bin", default=os.environ.get(
        "ESUYO_BIN",
        str(pathlib.Path(os.environ.get("ESUYO_TARGET", "target")) / "release" / "esuyo-server")))
    ap.add_argument("--keep-work", action="store_true")
    args = ap.parse_args()

    if not pathlib.Path(args.bin).exists():
        print(f"server binary not found: {args.bin}", file=sys.stderr)
        return 2
    work = pathlib.Path(args.work)
    if work.exists() and not args.keep_work:
        shutil.rmtree(work)
    work.mkdir(parents=True, exist_ok=True)

    modes = ["standalone", "manual", "raft", "diskfull"] if args.mode == "all" else [args.mode]
    for m in modes:
        print(f"===== MODE {m} seed={args.seed} cycles={args.cycles} =====", flush=True)
        try:
            {"standalone": run_standalone, "manual": run_manual,
             "raft": run_raft, "diskfull": run_diskfull}[m](args)
        except SystemExit as e:
            fail(f"mode {m} aborted: {e}")
        except Exception as e:
            import traceback
            traceback.print_exc()
            fail(f"mode {m} harness exception: {e!r}")

    print(f"\n===== SUMMARY seed={args.seed}: {len(FAILURES)} failure(s), {len(WARNINGS)} warning(s) =====")
    for f in FAILURES:
        print(f"FAIL: {f}")
    for w in WARNINGS:
        print(f"WARN: {w}")
    if FAILURES:
        print("CRASH TORTURE: FAILED")
        return 1
    print("CRASH TORTURE: PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
