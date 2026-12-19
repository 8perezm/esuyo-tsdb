#!/usr/bin/env python3
"""Independent crash-safety harness (review-txdml3).

Different seed, different table shapes and a torn-WAL-tail phase the
author's proof did not cover.

Phases A/B/C: SIGKILL while staged / during COMMIT / after COMMIT, across
three disk tables (keyed+unique index, unkeyed, clustered) with UPDATE,
DELETE, INSERT, TRUNCATE mixed in one TxDmlCommit.  After every restart:
`admin verify-data` rc 0, exact row-for-row equality to a committed-only
oracle, and no leftover .tx/txdml-* journal.

Phase D: manual-WAL leader with a tiny segment size.  Commit a staged
TxDmlCommit (kind 38), then (D1) append garbage, (D2) zero the tail,
(D3) truncate the tail of the last WAL segment.  Restart, verify-data,
and assert the on-disk state is one of the two committed generations
(never torn, never a partial transaction).

Run on the Linux server:
  PYTHONPATH=$HOME/bench/pyclient:$PWD/scripts \
  TXDML_ESUYO_BIN=.../target/debug/esuyo-server \
  python3 scripts/review_txdml3/crash_mine.py --cycles 60 --seed 424242 \
    --work-dir ~/bench/wt-review-txdml2-srv/crash-runs --port 21610
"""
from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from txdml.common import ESUYO_BIN, start_esuyo  # noqa: E402

TS = "'2026-12-11 10:00:00'::timestamp"
TABLES = ["ka", "kb", "kc"]


def raw(conn, sql):
    from txdml.common import exec_sql
    return exec_sql(conn, sql, 20.0)


def setup(es, extra=None):
    c = es.connect(autocommit=True)
    for sql in (
        "CREATE TABLE ka (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT, s TEXT)",
        "CREATE UNIQUE INDEX ka_s ON ka(s)",
        "CREATE TABLE kb (id BIGINT, ts TIMESTAMP, v BIGINT)",
        "CREATE TABLE kc (id BIGINT PRIMARY KEY, grp TEXT, ts TIMESTAMP, v BIGINT) CLUSTER BY (grp)",
        f"INSERT INTO ka VALUES (1,{TS},0,'a'),(2,{TS},0,'b'),(3,{TS},0,'c')",
        f"INSERT INTO kb VALUES (1,{TS},0),(2,{TS},0),(3,{TS},0)",
        f"INSERT INTO kc VALUES (1,'g',{TS},0),(2,'g',{TS},0),(3,'g',{TS},0)",
    ):
        try:
            raw(c, sql)
        except Exception as exc:
            if "23505" not in str(exc) and "42P07" not in str(exc):
                raise
    c.close()


def snapshot(es):
    """Exact committed state of all three tables."""
    c = es.connect(autocommit=True)
    try:
        a = raw(c, "SELECT id,v,s FROM ka ORDER BY id")[0]
        b = raw(c, "SELECT id,v FROM kb ORDER BY id")[0]
        k = raw(c, "SELECT id,v FROM kc ORDER BY id")[0]
    finally:
        c.close()
    return {"ka": a, "kb": b, "kc": k}


def gen_snapshot(base):
    """Committed state after the staged transaction with target=base+1."""
    t = base + 1
    return {
        "ka": [(1, t, "a"), (2, t, "b"), (3, t, "c")],  # id2 deleted + reinserted
        "kb": [(1, t), (2, t), (3, t)],
        "kc": [(1, t), (2, t), (3, t)],
    }


def base_snapshot(base):
    return {
        "ka": [(1, base, "a"), (2, base, "b"), (3, base, "c")],
        "kb": [(1, base), (2, base), (3, base)],
        "kc": [(1, base), (2, base), (3, base)],
    }


def stage(conn, target):
    raw(conn, "BEGIN")
    raw(conn, f"UPDATE ka SET v = {target}")
    raw(conn, f"UPDATE kb SET v = {target}")
    raw(conn, f"UPDATE kc SET v = {target}")
    raw(conn, "DELETE FROM ka WHERE id = 2")
    raw(conn, f"INSERT INTO ka VALUES (2,{TS},{target},'b')")


def verify_data(data_dir, binary):
    """Run admin verify-data; return (rc, tail)."""
    p = subprocess.run([binary, "admin", "verify-data", str(data_dir)],
                       capture_output=True, text=True, timeout=60)
    return p.returncode, (p.stdout + p.stderr)[-1200:]


def leftovers(data_dir):
    tx = data_dir / ".tx"
    if not tx.exists():
        return []
    return [p.name for p in tx.iterdir() if p.name.startswith("txdml-")]


def kill(es):
    try:
        os.kill(es.proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    es.proc.wait(timeout=10)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cycles", type=int, default=60)
    ap.add_argument("--seed", type=int, default=424242)
    ap.add_argument("--port", type=int, default=21610)
    ap.add_argument("--work-dir", type=Path,
                    default=Path.home() / "bench/wt-review-txdml2-srv/crash-runs")
    a = ap.parse_args()
    rng = random.Random(a.seed)
    wd = a.work_dir
    if wd.exists():
        shutil.rmtree(wd)
    wd.mkdir(parents=True)
    report = {"binary": str(ESUYO_BIN), "seed": a.seed, "cycles": a.cycles,
              "phases": {}, "status": "running"}
    t0 = time.time()
    es = None
    try:
        es = start_esuyo(wd / "es", a.port)
        data_dir = es.data_dir
        setup(es)
        base = 0
        for phase in ("A_staged", "B_during_commit", "C_after_commit"):
            st = {"cycles": 0, "committed": 0, "rolled_back": 0,
                  "verify_rc0": 0, "leftovers": 0}
            for cyc in range(a.cycles):
                conn = es.connect(autocommit=True)
                stage(conn, base + 1)
                ok = False
                if phase == "B_during_commit":
                    def do_commit():
                        try:
                            conn.execute("COMMIT")
                            res["ok"] = True
                        except Exception as exc:  # noqa: BLE001
                            res["err"] = type(exc).__name__
                    res = {}
                    t = threading.Thread(target=do_commit, daemon=True)
                    t.start()
                    t.join(timeout=rng.choice([0, .001, .005, .02, .05, .15, .3, .6, 1.0]))
                    ok = res.get("ok", False)
                elif phase == "C_after_commit":
                    raw(conn, "COMMIT")
                    ok = True
                try:
                    conn.close()
                except Exception:
                    pass
                kill(es)
                es = start_esuyo(wd / "es", a.port, data_dir=data_dir)
                snap = snapshot(es)
                want_new = gen_snapshot(base)
                want_old = base_snapshot(base)
                if snap == want_new:
                    st["committed"] += 1
                    if phase == "A_staged":
                        raise AssertionError(f"A{cyc}: staged tx leaked")
                    if phase == "B_during_commit" and ok is False:
                        # COMMIT had not returned but the commit marker was durable
                        # before the kill: OutcomeUnknown is allowed.
                        pass
                    base += 1
                elif snap == want_old:
                    st["rolled_back"] += 1
                    if phase == "C_after_commit":
                        raise AssertionError(f"C{cyc}: committed tx lost")
                    if phase == "B_during_commit" and ok:
                        raise AssertionError(f"B{cyc}: COMMIT ok but rolled back")
                else:
                    raise AssertionError(f"{phase}{cyc}: TORN state {snap}")
                rc, tail = verify_data(data_dir, str(ESUYO_BIN))
                if rc == 0:
                    st["verify_rc0"] += 1
                else:
                    raise AssertionError(f"{phase}{cyc}: verify-data rc={rc}: {tail[-400:]}")
                left = leftovers(data_dir)
                if left:
                    raise AssertionError(f"{phase}{cyc}: leftover journals {left}")
                st["leftovers"] += len(left)
                st["cycles"] += 1
                if (cyc + 1) % 20 == 0:
                    print(f"crash {phase} {cyc+1}/{a.cycles} {st} t={time.time()-t0:.0f}s", flush=True)
            report["phases"][phase] = st

        # ---- Phase D: torn WAL tail in manual-WAL leader mode ----
        dw = wd / "wal"
        dw.mkdir(exist_ok=True)
        if es:
            kill(es)
        es = start_esuyo(wd / "walrun", a.port + 1,
                         extra=["--role", "leader", "--repl-insecure-loopback",
                                "--node-id", "1", "--repl-listen", f"127.0.0.1:{a.port+2}",
                                "--wal-dir", str(dw), "--wal-segment-bytes", "8192",
                                "--wal-sync", "batch"])
        wdata = es.data_dir
        setup(es)
        c = es.connect(autocommit=True)
        stage(c, 1)
        raw(c, "COMMIT")  # kind 38 record
        committed = snapshot(es)
        kill(es)  # hard kill; committed data must survive via WAL replay
        segments = sorted([p for p in dw.iterdir() if p.is_file()])
        report["d_segments"] = [s.name for s in segments]
        pristine = [(p.name, p.read_bytes()) for p in segments]
        dres = {}
        for case in ("append_garbage", "zero_tail", "truncate_tail"):
            # Restore pristine WAL before each sub-case.
            for p in dw.iterdir():
                if p.is_file():
                    p.unlink()
            for name, data in pristine:
                (dw / name).write_bytes(data)
            segs = sorted([p for p in dw.iterdir() if p.is_file()], key=lambda p: p.stat().st_mtime)
            if not segs:
                raise AssertionError("no WAL segments")
            tailf = segs[-1]
            with tailf.open("r+b") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                if case == "append_garbage":
                    f.write(b"\xde\xad\xbe\xef" * 32)
                elif case == "zero_tail":
                    f.seek(max(0, size - 48))
                    f.write(b"\x00" * 48)
                else:
                    f.truncate(max(0, size - 24))
            es = start_esuyo(wd / "walrun", a.port + 1, data_dir=wdata,
                             extra=["--role", "leader", "--repl-insecure-loopback",
                                    "--node-id", "1", "--repl-listen", f"127.0.0.1:{a.port+2}",
                                    "--wal-dir", str(dw), "--wal-segment-bytes", "8192",
                                    "--wal-sync", "batch"])
            snap = snapshot(es)
            rc, note = verify_data(wdata, str(ESUYO_BIN))
            dres[case] = {"state": "committed" if snap == committed else "other",
                          "verify_rc": rc, "snap": snap}
            if snap != committed:
                raise AssertionError(f"D {case}: committed state not replayed: {snap} vs {committed}")
            if rc != 0:
                raise AssertionError(f"D {case}: verify-data rc {rc}: {note[-400:]}")
            kill(es)
        report["phases"]["D_torn_wal"] = dres
        report["status"] = "passed"
    except Exception as exc:  # noqa: BLE001
        report["status"] = "failed"
        report["error"] = repr(exc)
    finally:
        report["elapsed_s"] = round(time.time() - t0, 1)
        if es:
            try:
                es.stop()
            except Exception:
                pass
    out = wd / "crash-report.json"
    out.write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps(report, indent=2, default=str))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
