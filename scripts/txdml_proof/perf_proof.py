#!/usr/bin/env python3
"""Proof 3e (feat/txdml2): release-vs-release speed vs main, 3 alternations.

For each of 3 alternations (AB / BA / AB order), on the laptop:
  W1 INSERT 100k rows (autocommit executemany, batches of 1000)
  W2 COPY 5M rows from a pre-generated CSV (server-side file COPY)
  W3 full-scan aggregate SELECT over the 5M-row table
  W4 GROUP BY over the 5M-row table
each against a fresh server instance of the new (merged) and old
(main) binaries. Every timed piece must be run by the caller under
~/bench/run/quiet; this script refuses to run unless TXDML_PERF_QUIET=1
is set by the orchestrating shell wrapper (see results notes).

Usage (laptop):
  TXDML_PERF_QUIET=1 PYTHONPATH=$HOME/bench/pyclient \
    python3 perf_proof.py --new-bin esuyo-new --old-bin esuyo-main \
      --work-dir /dev/shm/txdml2-perf --out perf-report.json
Ports: 21230 (new) / 21231 (old), freed between reps.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

CSV_ROWS = 5_000_000
INSERT_ROWS = 100_000


def gen_csv(path: Path):
    if path.exists() and path.stat().st_size > 100_000_000:
        return
    with path.open("w") as f:
        out = []
        for i in range(CSV_ROWS):
            out.append(f"{i},2026-12-11 10:00:00,{i % 1000},{i % 100000}\n")
            if len(out) >= 10000:
                f.write("".join(out))
                out = []
        if out:
            f.write("".join(out))


def start(binpath: Path, port: int, data: Path, log: Path):
    data.mkdir(parents=True, exist_ok=True)
    (data.parent / "copy").mkdir(parents=True, exist_ok=True)
    lf = log.open("ab")
    proc = subprocess.Popen(
        [str(binpath), "--data-dir", str(data), "--listen", f"127.0.0.1:{port}",
         "--auth", "trust", "--user", "esuyo", "--wal-sync", "batch",
         "--copy-dir", str(data.parent / "copy")],
        stdout=lf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    import psycopg
    deadline = time.time() + 60
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early rc={proc.returncode} log={log}")
        try:
            c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                                dbname="esuyo", connect_timeout=2, autocommit=True)
            c.close()
            return proc
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("server did not become ready")


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def bench_one(label, binpath, port, work: Path, csv: Path):
    import psycopg
    data = work / f"data-{label}"
    if data.exists():
        shutil.rmtree(data)  # fresh instance per rep, like-for-like
    log = work / f"{label}.log"
    res = {}
    proc = start(binpath, port, data, log)
    try:
        conn = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                               dbname="esuyo", autocommit=True, connect_timeout=5)
        cur = conn.cursor()
        cur.execute("CREATE TABLE ins_t (id BIGINT, ts TIMESTAMP, k BIGINT, v BIGINT)")
        cur.execute("CREATE TABLE copy_t (id BIGINT, ts TIMESTAMP, k BIGINT, v BIGINT)")
        rows = [(i, "2026-12-11 10:00:00", i % 1000, i % 100000) for i in range(INSERT_ROWS)]
        t0 = time.time()
        with conn.cursor() as cx:
            # executemany in batches of 1000 statements
            for s in range(0, INSERT_ROWS, 1000):
                cx.executemany("INSERT INTO ins_t VALUES (%s,%s,%s,%s)", rows[s:s + 1000])
        res["insert_100k_s"] = round(time.time() - t0, 3)
        t0 = time.time()
        cur.execute(f"COPY copy_t FROM '{csv}' WITH (FORMAT csv)")
        res["copy_5m_s"] = round(time.time() - t0, 3)
        t0 = time.time()
        cur.execute("SELECT count(*), sum(v), min(v), max(v) FROM copy_t")
        cur.fetchone()
        res["scan_agg_s"] = round(time.time() - t0, 3)
        t0 = time.time()
        cur.execute("SELECT k, count(*), sum(v) FROM copy_t GROUP BY k ORDER BY k")
        cur.fetchall()
        res["groupby_s"] = round(time.time() - t0, 3)
        conn.close()
    finally:
        stop(proc)
    return res


def main() -> int:
    if os.environ.get("TXDML_PERF_QUIET") != "1":
        print("REFUSING: run under ~/bench/run/quiet with TXDML_PERF_QUIET=1", flush=True)
        return 2
    ap = argparse.ArgumentParser()
    ap.add_argument("--new-bin", type=Path, required=True)
    ap.add_argument("--old-bin", type=Path, required=True)
    ap.add_argument("--work-dir", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    csv = args.work_dir / "copy" / "perf5m.csv"
    csv.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    gen_csv(csv)
    report = {"csv_gen_s": round(time.time() - t0, 1), "reps": [], "status": "running"}
    try:
        for r in range(args.reps):
            order = [("new", args.new_bin, 21230), ("old", args.old_bin, 21231)]
            if r % 2 == 1:
                order.reverse()
            rep = {"rep": r, "order": [o[0] for o in order]}
            for label, binpath, port in order:
                rep[label] = bench_one(label, binpath, port, args.work_dir, csv)
                print(f"rep{r} {label}: {rep[label]}", flush=True)
            report["reps"].append(rep)
        for w in ("insert_100k_s", "copy_5m_s", "scan_agg_s", "groupby_s"):
            newv = [rep["new"][w] for rep in report["reps"]]
            oldv = [rep["old"][w] for rep in report["reps"]]
            mn, mo = statistics.median(newv), statistics.median(oldv)
            report.setdefault("summary", {})[w] = {
                "new_median_s": mn, "old_median_s": mo,
                "regression_pct": round(100.0 * (mn - mo) / mo, 2) if mo else None}
        report["status"] = "passed"
    except Exception as exc:  # noqa: BLE001
        report["status"] = "failed"
        report["error"] = repr(exc)
    args.out.write_text(json.dumps(report, indent=2))
    print(json.dumps(report.get("summary", {"error": report.get("error")}), indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
