"""Harness driver: esuyo-server vs PostgreSQL 18.7, seeded campaigns.

Run on the Linux benchmark host:

    PYTHONPATH=$HOME/bench/pyclient:$PWD/scripts \
    python3 -m fuzz_sql.harness \
        --esuyo-bin ~/bench/wt-fuzz-sql-srv/target/release/esuyo-server \
        --pg-port 19751 --esuyo-port 19760 \
        --seeds 450 --out ~/bench/wt-fuzz-sql-srv/report.json

The harness owns (starts/stops) only the esuyo-server process it
launches, on loopback port 19760, with a fresh data dir per phase
chunk.  PostgreSQL must already be running (user-space PG 18.7, port
19751 in the campaign; setup commands are in this package).
Every query is bounded by an alarm; a server death is recorded as a
CRASH finding and the esuyo process is restarted.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

try:
    import psycopg
except ImportError:  # unit tests for RawClient run without the client lib
    psycopg = None  # type: ignore[assignment]

from . import compare as C
from . import gen as G

QUERY_TIMEOUT = 8.0
SETUP_TIMEOUT = 30.0


class _Timeout(Exception):
    pass


def _alarm(signum, frame):  # noqa: ARG001
    raise _Timeout()


def _timed(fn, secs):
    signal.setitimer(signal.ITIMER_REAL, secs)
    try:
        return fn()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


# ---------------------------------------------------------------------------
# Raw simple-protocol client (exact wire text; trust auth only)
# ---------------------------------------------------------------------------

def _read_exact(sock: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("eof from server")
        buf += chunk
    return buf


class RawClient:
    """Minimal PostgreSQL simple-query client: text results verbatim."""

    def __init__(self, host: str, port: int, user: str, db: str):
        self.sock = socket.create_connection((host, port), timeout=10)
        body = struct.pack("!I", 196608)
        for k, v in (("user", user), ("database", db)):
            body += k.encode() + b"\0" + v.encode() + b"\0"
        body += b"\0"
        self.sock.sendall(struct.pack("!i", len(body) + 4) + body)
        self._until_ready(initial=True)

    def _read_msg(self):
        hdr = _read_exact(self.sock, 5)
        typ = chr(hdr[0])
        ln = struct.unpack("!i", hdr[1:5])[0]
        body = _read_exact(self.sock, ln - 4)
        return typ, body

    def _until_ready(self, initial: bool = False):
        rows, oids, err = [], [], None
        while True:
            typ, body = self._read_msg()
            if typ == "T":
                nf = struct.unpack("!h", body[:2])[0]
                off = 2
                oids = []
                for _ in range(nf):
                    end = body.index(b"\0", off)
                    off = end + 1 + 4 + 2 + 4 + 2 + 4 + 2
                    oids.append(struct.unpack("!i", body[off - 12:off - 8])[0])
            elif typ == "D":
                nf = struct.unpack("!h", body[:2])[0]
                off, row = 2, []
                for _ in range(nf):
                    ln = struct.unpack("!i", body[off:off + 4])[0]
                    off += 4
                    if ln < 0:
                        row.append(None)
                    else:
                        row.append(body[off:off + ln].decode("utf-8", "replace"))
                        off += ln
                rows.append(tuple(row))
            elif typ == "E":
                fields = {}
                off = 0
                while off < len(body) and body[off] != 0:
                    code = chr(body[off])
                    end = body.index(b"\0", off)
                    fields[code] = body[off + 1:end].decode("utf-8", "replace")
                    off = end + 1
                err = {"state": fields.get("C"), "err": fields.get("M", "")[:200]}
            elif typ == "Z":
                break
            elif typ == "R":
                code = struct.unpack("!i", body[:4])[0]
                if code != 0:
                    raise RuntimeError(f"raw client: unsupported auth {code}")
            # S/K/C/N/A otherwise ignored
        return rows, oids, err

    def query(self, sql: str) -> dict:
        q = sql.encode() + b"\0"
        self.sock.sendall(b"Q" + struct.pack("!i", len(q) + 4) + q)
        try:
            rows, oids, err = self._until_ready()
        except (ConnectionError, OSError) as e:
            return {"ok": False, "rows": [], "oids": [], "err": str(e),
                    "state": None, "crash": True}
        if err is not None:
            return {"ok": False, "rows": [], "oids": [], "crash": False, **err}
        return {"ok": True, "rows": rows, "oids": oids, "err": None,
                "state": None, "crash": False}

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Server management (esuyo subprocess owned by this harness)
# ---------------------------------------------------------------------------

class EsServer:
    def __init__(self, binary: str, port: int, mode: str):
        self.binary, self.port, self.mode = binary, port, mode
        self.proc: subprocess.Popen | None = None
        self.datadir: str | None = None
        self.log = None

    def start(self):
        self.stop()
        if self.mode == "mem":
            data = ":memory:"
        else:
            base = os.environ.get("FUZZSQL_DATADIR",
                                  os.path.expanduser("~/bench/wt-review-fuzz-sql2-srv"))
            os.makedirs(base, exist_ok=True)
            self.datadir = tempfile.mkdtemp(prefix="fuzzsql-", dir=base)
            data = self.datadir
        logpath = os.path.join(tempfile.gettempdir(), f"esuyo-{self.port}.log")
        self.log = open(logpath, "ab")
        self.proc = subprocess.Popen(
            [self.binary, "--data-dir", data, "--listen", f"127.0.0.1:{self.port}",
             "--auth", "trust", "--user", "esuyo"],
            stdout=self.log, stderr=self.log, stdin=subprocess.DEVNULL)
        deadline = time.time() + 30
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"esuyo-server exited early rc={self.proc.returncode}")
            try:
                with psycopg.connect(self.dsn(), autocommit=True,
                                     connect_timeout=2) as c:
                    c.execute("SELECT 1")
                return
            except Exception:
                time.sleep(0.2)
        raise RuntimeError("esuyo-server did not become ready")

    def stop(self):
        if self.proc is not None:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=5)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
            self.proc = None
        if self.log is not None:
            try:
                self.log.close()
            except Exception:
                pass
            self.log = None
        if self.datadir and os.path.isdir(self.datadir):
            shutil.rmtree(self.datadir, ignore_errors=True)
            self.datadir = None

    def dsn(self):
        return f"host=127.0.0.1 port={self.port} dbname=esuyo user=esuyo"


# ---------------------------------------------------------------------------
# Loading / storage states
# ---------------------------------------------------------------------------

STORAGES = ["plain", "sealed", "compressed", "clustered", "mutated"]


def execute(cur, sql: str, binary: bool = False) -> dict:
    try:
        if binary:
            cur.execute(sql)
        else:
            cur.execute(sql)
        if cur.description is None:
            return {"ok": True, "rows": [], "oids": [], "err": None, "state": None}
        rows = [tuple(r) for r in cur.fetchall()]
        oids = [d.type_code for d in cur.description]
        return {"ok": True, "rows": rows, "oids": oids, "err": None, "state": None}
    except _Timeout:
        raise
    except BaseException as e:  # noqa: BLE001
        return {"ok": False, "rows": [], "oids": [],
                "err": str(e).splitlines()[0][:300] if str(e) else type(e).__name__,
                "state": C.sqlstate(e), "crash": C.is_crash(e)}


def load_dataset(pg_cur, es_cur, ds: G.Dataset, storage: str) -> None:
    # SEAL/COMPRESS require a CLUSTER BY table in this engine
    # (USER-GUIDE: "Sealing a table without CLUSTER BY is an error"), so
    # the sealed/compressed/clustered states all use a clustered t and
    # seal/compress t only; u and q stay plain-disk.
    clustered = storage in ("sealed", "compressed", "clustered")
    for sql in G.create_sql(clustered=clustered, pg=True):
        r = execute(pg_cur, sql)
        assert r["ok"], f"pg setup: {sql[:60]} {r['err']}"
    for sql in G.create_sql(clustered=clustered, pg=False):
        r = execute(es_cur, sql)
        assert r["ok"], f"es setup: {sql[:60]} {r['err']}"
    for _tbl, sql in G.insert_sql(ds):
        for cur, who in ((pg_cur, "pg"), (es_cur, "es")):
            r = execute(cur, sql)
            assert r["ok"], f"{who} insert: {r['err']}"
    if storage in ("sealed", "compressed", "clustered"):
        r = execute(es_cur, "SEAL TABLE t")
        assert r["ok"], f"seal t: {r['err']}"
    if storage == "compressed":
        r = execute(es_cur, "COMPRESS TABLE t")  # newest day stays open
        assert r["ok"], f"compress t: {r['err']}"
    if storage == "mutated":
        dm = ["DELETE FROM t WHERE id % 5 = 2",
              "UPDATE t SET s = 'mut' WHERE id = 3",
              "DELETE FROM u WHERE kid = 2",
              "UPDATE q SET px = px + 1 WHERE qid = 2"]
        for sql in dm:
            for cur, who in ((pg_cur, "pg"), (es_cur, "es")):
                r = execute(cur, sql)
                assert r["ok"], f"{who} mutate {sql}: {r['err']}"
        for tbl in ("t", "u", "q"):
            execute(es_cur, f"VACUUM TABLE {tbl}")


def pattern(sql: str) -> str:
    s = re.sub(r"'(?:[^']|'')*'", "'?'", sql)
    s = re.sub(r"\b\d+(\.\d+)?\b", "#", s)
    return re.sub(r"\s+", " ", s).strip()[:200]


def fmt_rows(rows, limit: int = 12) -> str:
    if not rows:
        return "(empty)"
    lines = []
    for r in rows[:limit]:
        lines.append(" | ".join("NULL" if v is None else repr(v) for v in r))
    if len(rows) > limit:
        lines.append(f"... ({len(rows) - limit} more)")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Minimization (row-level delta debug over table t)
# ---------------------------------------------------------------------------

def _fails(pg_cur, es_cur, ds: G.Dataset, q: G.Query, storage: str,
           want_class: str) -> bool:
    try:
        _timed(lambda: load_dataset(pg_cur, es_cur, ds, storage), SETUP_TIMEOUT)
        p = _timed(lambda: execute(pg_cur, q.pg_sql), QUERY_TIMEOUT)
        e = _timed(lambda: execute(es_cur, q.es_sql), QUERY_TIMEOUT)
        cls = C.classify(p, e, q.ordered)["class"]
        return cls == want_class or (want_class == "A" and cls == "D")
    except BaseException:
        return False


def minimize(pg_cur, es_cur, ds: G.Dataset, q: G.Query, storage: str,
             want_class: str) -> dict:
    cur = ds.clone()
    # greedy row removal over t
    changed = True
    while changed:
        changed = False
        for i in range(len(cur.rows)):
            trial = cur.clone()
            del trial.rows[i]
            if _fails(pg_cur, es_cur, trial, q, storage, want_class):
                cur = trial
                changed = True
                break
    return {"t_rows": len(cur.rows),
            "row_sql": [G.row_sql(r) for r in cur.rows]}


# ---------------------------------------------------------------------------
# Campaign
# ---------------------------------------------------------------------------

class Campaign:
    def __init__(self, args):
        self.args = args
        pg_user = os.environ.get("ESUYO_ORACLE_USER", "postgres")
        self.pg_dsn = (f"host=127.0.0.1 port={args.pg_port} "
                       f"dbname=postgres user={pg_user}")
        self.es = EsServer(args.esuyo_bin, args.esuyo_port, "mem")
        self.report = {
            "args": {k: str(v) for k, v in vars(args).items()},
            "counts": {"queries": 0, "executions": 0, "A": 0, "B": 0,
                       "C": 0, "D": 0, "CRASH": 0, "OK": 0, "KNOWN": 0,
                       "raw_text_diff": 0, "binary_diff": 0,
                       "by_category": {}, "by_storage": {}},
            "findings": [], "known": [], "crashes": [], "setup_errors": [],
        }
        self.seen: dict[str, dict] = {}
        self.t0 = time.time()

    # -- result recording ---------------------------------------------------
    def record(self, cls: dict, q: G.Query, seed: int, storage: str,
               pg: dict, es: dict, phase: str, extra: str = ""):
        k = cls["class"]
        c = self.report["counts"]
        detail = cls["detail"] + (f" [{extra}]" if extra else "")
        known = q.known or (C.known_tag(detail) if k == "D" else None)
        if q.known and k != "OK":
            known = q.known
        if known and k not in ("OK", "CRASH"):
            c["KNOWN"] += 1
            self.report["known"].append({
                "seed": seed, "category": q.category, "name": q.name,
                "class": k, "known": known, "storage": storage,
                "sql": q.es_sql, "detail": detail})
            return
        c[k] = c.get(k, 0) + 1
        bycat = c["by_category"].setdefault(q.category, {})
        bycat[k] = bycat.get(k, 0) + 1
        byst = c["by_storage"].setdefault(storage or phase, {})
        byst[k] = byst.get(k, 0) + 1
        if k == "OK":
            return
        key = (k, q.category, pattern(q.es_sql))
        if key in self.seen:
            self.seen[key]["occurrences"] += 1
            return
        rec = {
            "class": k, "category": q.category, "name": q.name, "seed": seed,
            "storage": storage, "phase": phase, "known": known,
            "es_sql": q.es_sql, "pg_sql": q.pg_sql, "ordered": q.ordered,
            "detail": detail, "occurrences": 1,
            "pg_state": pg.get("state"), "es_state": es.get("state"),
            "pg": (fmt_rows(pg["rows"]) if pg.get("ok") else
                   f"ERROR {pg.get('state')}: {pg.get('err')}"),
            "es": (fmt_rows(es["rows"]) if es.get("ok") else
                   f"ERROR {es.get('state')}: {es.get('err')}"),
        }
        self.seen[key] = rec
        self.report["findings"].append(rec)
        if k == "CRASH":
            self.report["crashes"].append(rec)

    # -- one dataset ---------------------------------------------------------
    def run_dataset(self, pg_cur, es_cur, ds: G.Dataset, storage: str,
                    phase: str, pg_raw, es_raw, pg_bcur=None, es_bcur=None):
        args = self.args
        load_dataset(pg_cur, es_cur, ds, storage)
        queries = G.gen_queries(ds.seed)
        for qi, q in enumerate(queries):
            self.report["counts"]["queries"] += 1
            try:
                p = _timed(lambda: execute(pg_cur, q.pg_sql), QUERY_TIMEOUT)
                e = _timed(lambda: execute(es_cur, q.es_sql), QUERY_TIMEOUT)
            except _Timeout:
                p = {"ok": False, "rows": [], "oids": [], "err": "timeout",
                     "state": None}
                e = {"ok": False, "rows": [], "oids": [], "err": "timeout",
                     "state": None, "crash": True}
                self.record({"class": "CRASH", "detail": "query timeout"},
                            q, ds.seed, storage, p, e, phase)
                self._recover(storage)
                # reload dataset after recovery, then continue with next query
                ds2 = ds
                load_dataset(pg_cur, es_cur, ds2, storage)
                continue
            self.report["counts"]["executions"] += 2
            cls = C.classify(p, e, q.ordered)
            self.record(cls, q, ds.seed, storage, p, e, phase)
            if cls.get("class") == "CRASH":
                self._recover(storage)
                load_dataset(pg_cur, es_cur, ds.clone(), storage)
                continue
            # Binary/raw checks only add signal where the typed (text
            # format) comparison already agreed; otherwise the finding
            # is already recorded once.
            if cls["class"] == "OK" and args.binary_every and qi % args.binary_every == 0:
                self._binary_check(pg_bcur or pg_cur, es_bcur or es_cur,
                                   q, ds.seed, storage, phase)
            if cls["class"] == "OK" and args.raw_every and qi % args.raw_every == 0 and pg_raw and es_raw:
                self._raw_check(pg_raw, es_raw, q, ds.seed, storage, phase)
        # mutating DML probes every Nth dataset (dml table reset each time)
        if ds.seed % max(1, args.dml_every) == 0:
            self._dml_probes(pg_cur, es_cur, ds, storage, phase)

    def _binary_check(self, pg_cur, es_cur, q, seed, storage, phase):
        pb = _timed(lambda: execute(pg_cur, q.pg_sql, binary=True), QUERY_TIMEOUT)
        eb = _timed(lambda: execute(es_cur, q.es_sql, binary=True), QUERY_TIMEOUT)
        cls = C.classify(pb, eb, q.ordered)
        if cls["class"] != "OK":
            self.report["counts"]["binary_diff"] += 1
            self.record(cls, q, seed, storage, pb, eb, phase, extra="binary")

    def _raw_check(self, pg_raw, es_raw, q, seed, storage, phase):
        try:
            p = _timed(lambda: pg_raw.query(q.pg_sql), QUERY_TIMEOUT)
            e = _timed(lambda: es_raw.query(q.es_sql), QUERY_TIMEOUT)
        except _Timeout:
            return
        if p.get("ok") and e.get("ok"):
            if not C.text_rows_equal(p["rows"], e["rows"], q.ordered):
                self.report["counts"]["raw_text_diff"] += 1
                pi = p["rows"] if q.ordered else sorted(p["rows"])
                ei = e["rows"] if q.ordered else sorted(e["rows"])
                diff = ""
                for i in range(max(len(pi), len(ei))):
                    a = pi[i] if i < len(pi) else "<missing>"
                    b = ei[i] if i < len(ei) else "<missing>"
                    if a != b:
                        diff = f"text-format row{i}: PG={a!r} ES={b!r}"
                        break
                self.record({"class": "D", "detail": diff}, q, seed, storage,
                            p, e, phase, extra="raw-text")
        elif p.get("ok") != e.get("ok"):
            # typed side already classified the error mismatch; binary/raw
            # error disagreements are recorded by caller via typed path.
            pass

    def _dml_probes(self, pg_cur, es_cur, ds, storage, phase):
        for q in G.DML_PROBES:
            reset = ["DROP TABLE IF EXISTS dml",
                     "CREATE TABLE dml (id INT, v INT, s TEXT)",
                     "INSERT INTO dml VALUES (1,10,'a'),(2,20,'b'),(3,30,'c')"]
            for sql in reset:
                execute(pg_cur, sql)
                execute(es_cur, sql)
            p = _timed(lambda: execute(pg_cur, q.pg_sql), QUERY_TIMEOUT)
            e = _timed(lambda: execute(es_cur, q.es_sql), QUERY_TIMEOUT)
            cls = C.classify(p, e, False)
            self.record(cls, q, ds.seed, storage, p, e, phase)

    def _recover(self, storage):
        """Restart esuyo (mem or disk) after a crash/timeout."""
        self.es.start()
        # caller reloads the dataset with fresh connections/cursors

    # -- phases ---------------------------------------------------------------
    def run_phase(self, phase: str, seeds: list[int], storage_for_seed):
        args = self.args
        mode = "mem" if phase == "mem" else "disk"
        self.es.mode = mode
        self.es.start()
        pg_raw = es_raw = None
        try:
            pg_raw = RawClient("127.0.0.1", args.pg_port,
                               os.environ.get("ESUYO_ORACLE_USER", "postgres"),
                               "postgres")
            es_raw = RawClient("127.0.0.1", args.esuyo_port, "esuyo", "esuyo")
        except Exception as ex:
            print(f"raw clients unavailable ({ex}); raw-text checks skipped",
                  flush=True)
            pg_raw = es_raw = None
        try:
            with psycopg.connect(self.pg_dsn, autocommit=True) as pgc, \
                 psycopg.connect(self.es.dsn(), autocommit=True) as esc:
                pg_cur, es_cur = pgc.cursor(), esc.cursor()
                pg_bcur = pgc.cursor(binary=True)
                es_bcur = esc.cursor(binary=True)
                try:
                    pg_cur.execute("SET timezone = 'UTC'")
                except Exception:
                    pass
                for n, seed in enumerate(seeds):
                    if mode == "disk" and n and n % args.restart_every == 0:
                        # fresh data dir: avoids WAL-apply accumulation
                        esc.close()
                        self.es.start()
                        esc = psycopg.connect(self.es.dsn(), autocommit=True)
                        es_cur = esc.cursor()
                        es_bcur = esc.cursor(binary=True)
                        if es_raw:
                            es_raw.close()
                            es_raw = RawClient("127.0.0.1", args.esuyo_port,
                                               "esuyo", "esuyo")
                    ds = G.gen_dataset(seed)
                    storage = storage_for_seed(seed)
                    try:
                        self.run_dataset(pg_cur, es_cur, ds, storage, phase,
                                         pg_raw, es_raw, pg_bcur, es_bcur)
                    except BaseException as ex:  # noqa: BLE001
                        if C.is_crash(ex) or isinstance(ex, AssertionError):
                            # dataset load/crash recovery: restart esuyo once
                            try:
                                self.es.start()
                                esc.close()
                                esc = psycopg.connect(self.es.dsn(), autocommit=True)
                                es_cur = esc.cursor()
                                es_bcur = esc.cursor(binary=True)
                                if es_raw:
                                    es_raw.close()
                                    es_raw = RawClient("127.0.0.1", args.esuyo_port,
                                                       "esuyo", "esuyo")
                                self.run_dataset(pg_cur, es_cur, ds, storage,
                                                 phase, pg_raw, es_raw,
                                                 pg_bcur, es_bcur)
                            except BaseException as ex2:  # noqa: BLE001
                                self.report["setup_errors"].append({
                                    "seed": seed, "storage": storage,
                                    "error": str(ex2)[:300]})
                        else:
                            self.report["setup_errors"].append({
                                "seed": seed, "storage": storage,
                                "error": str(ex)[:300]})
                    if (n + 1) % 25 == 0:
                        c = self.report["counts"]
                        print(f"[{phase}] {n+1}/{len(seeds)} seeds "
                              f"q={c['queries']} A={c.get('A',0)} "
                              f"B={c.get('B',0)} C={c.get('C',0)} "
                              f"D={c.get('D',0)} KNOWN={c.get('KNOWN',0)} "
                              f"CRASH={c.get('CRASH',0)} "
                              f"t={time.time()-self.t0:.0f}s", flush=True)
                        self.checkpoint()
        finally:
            for rc in (pg_raw, es_raw):
                if rc:
                    rc.close()
            self.es.stop()

    def checkpoint(self):
        out = Path(self.args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(self.report, indent=2, default=str),
                       encoding="utf-8")

    def minimize_findings(self):
        args = self.args
        todo = [f for f in self.report["findings"]
                if f["class"] in ("A", "B", "C")][:args.minimize_max]
        if not todo:
            return
        self.es.mode = "mem"
        self.es.start()
        try:
            with psycopg.connect(self.pg_dsn, autocommit=True) as pgc, \
                 psycopg.connect(self.es.dsn(), autocommit=True) as esc:
                pg_cur, es_cur = pgc.cursor(), esc.cursor()
                for rec in todo:
                    ds = G.gen_dataset(rec["seed"])
                    storage = rec["storage"] if rec["storage"] in STORAGES else "plain"
                    q = G.Query(rec["category"], rec["name"], rec["es_sql"],
                                rec["pg_sql"], rec["ordered"], rec.get("known"))
                    try:
                        rec["minimal"] = minimize(
                            pg_cur, es_cur, ds, q,
                            "plain" if storage == "plain" else storage,
                            rec["class"])
                    except BaseException as ex:  # noqa: BLE001
                        rec["minimal"] = {"error": str(ex)[:200]}
                    print(f"minimized {rec['class']} {rec['category']}/{rec['name']} "
                          f"seed={rec['seed']} -> t_rows={rec.get('minimal',{}).get('t_rows')}",
                          flush=True)
                    self.checkpoint()
        finally:
            self.es.stop()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pg-port", type=int, default=19751)
    ap.add_argument("--esuyo-port", type=int, default=19760)
    ap.add_argument("--esuyo-bin", required=True)
    ap.add_argument("--seeds", type=int, default=450, help="bulk mem datasets")
    ap.add_argument("--start", type=int, default=0)
    ap.add_argument("--disk-seed-mod", type=int, default=6,
                    help="run disk/storage phase for seeds divisible by this")
    ap.add_argument("--binary-every", type=int, default=7)
    ap.add_argument("--raw-every", type=int, default=5)
    ap.add_argument("--dml-every", type=int, default=10)
    ap.add_argument("--restart-every", type=int, default=25)
    ap.add_argument("--minimize", action="store_true")
    ap.add_argument("--minimize-max", type=int, default=30)
    ap.add_argument("--out", default="fuzz-sql-report.json")
    ap.add_argument("--phases", default="mem,disk")
    args = ap.parse_args(argv)

    signal.signal(signal.SIGALRM, _alarm)
    camp = Campaign(args)
    seeds = list(range(args.start, args.start + args.seeds))
    phases = args.phases.split(",")
    if "mem" in phases:
        camp.run_phase("mem", seeds, lambda s: "plain")
    if "disk" in phases:
        disk_seeds = [s for s in seeds if s % args.disk_seed_mod == 0]
        camp.run_phase("disk", disk_seeds,
                       lambda s: STORAGES[s % len(STORAGES)])
    if args.minimize:
        camp.minimize_findings()
    camp.checkpoint()
    c = camp.report["counts"]
    print("SUMMARY", json.dumps({k: c[k] for k in
          ("queries", "executions", "A", "B", "C", "D", "CRASH", "OK",
           "KNOWN", "raw_text_diff", "binary_diff") if k in c}),
          f"elapsed={time.time()-camp.t0:.0f}s", flush=True)
    print(f"distinct findings={len(camp.report['findings'])} "
          f"known={len(camp.report['known'])} "
          f"setup_errors={len(camp.report['setup_errors'])}", flush=True)
    print(f"report -> {args.out}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
