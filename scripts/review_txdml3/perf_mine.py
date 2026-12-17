#!/usr/bin/env python3
"""Independent release-vs-release speed harness (review-txdml3).

Every timed piece is launched under ~/bench/run/quiet (see report).
Fresh data dir per binary per alternation; 3 alternations AB / BA / AB.
Ports 21640 (new) / 21641 (old) on the laptop.

Usage:
  PYTHONPATH=$HOME/bench/pyclient python3 perf_mine.py \
    --new-bin NEW --old-bin OLD --work-dir /dev/shm/txdml3-perf \
    --order AB --rep 1 --out results/perf_mine.json
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

CSV_ROWS = 5_000_000
INSERT_ROWS = 100_000


def gen_csv(path: Path):
    if path.exists() and path.stat().st_size > 100_000_000:
        return
    with path.open("w") as f:
        buf = []
        for i in range(CSV_ROWS):
            buf.append(f"{i},2026-12-11 10:00:00,{i % 1000},{i % 100000}\n")
            if len(buf) >= 20000:
                f.write("".join(buf))
                buf = []
        if buf:
            f.write("".join(buf))


def start(binpath, port, data, copy_dir, log):
    data.mkdir(parents=True, exist_ok=True)
    copy_dir.mkdir(parents=True, exist_ok=True)
    lf = log.open("ab")
    proc = subprocess.Popen([str(binpath), "--data-dir", str(data),
                             "--listen", f"127.0.0.1:{port}", "--auth", "trust",
                             "--user", "esuyo", "--wal-sync", "batch",
                             "--copy-dir", str(copy_dir)],
                            stdout=lf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    import psycopg
    until = time.time() + 90
    while time.time() < until:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited rc={proc.returncode}: {log.read_text()[-500:]}")
        try:
            c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                                dbname="esuyo", connect_timeout=2, autocommit=True)
            c.close()
            return proc
        except Exception:
            time.sleep(0.2)
    raise RuntimeError(f"server {binpath} not ready")


def stop(proc):
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def bench_one(label, binpath, port, work, csv, transactional):
    import psycopg
    data = work / f"data-{label}"
    if data.exists():
        shutil.rmtree(data)
    proc = start(binpath, port, data, work / "copy", work / f"{label}.log")
    res = {}
    try:
        c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                            dbname="esuyo", autocommit=True, connect_timeout=5)
        cur = c.cursor()
        cur.execute("CREATE TABLE ins_t (id BIGINT, ts TIMESTAMP, k BIGINT, v BIGINT)")
        cur.execute("CREATE TABLE copy_t (id BIGINT, ts TIMESTAMP, k BIGINT, v BIGINT)")
        # W1: INSERT 100k autocommit via executemany batches of 1000
        rows = [(i, "2026-12-11 10:00:00", i % 1000, i % 100000) for i in range(INSERT_ROWS)]
        t0 = time.time()
        with c.cursor() as cx:
            for s in range(0, INSERT_ROWS, 1000):
                cx.executemany("INSERT INTO ins_t VALUES (%s,%s,%s,%s)", rows[s:s + 1000])
        res["insert_100k_s"] = round(time.time() - t0, 3)
        # W2: COPY 5M server-side file
        t0 = time.time()
        cur.execute(f"COPY copy_t FROM '{csv}' WITH (FORMAT csv)")
        res["copy_5m_s"] = round(time.time() - t0, 3)
        # W3/W4: scans (author's perf_proof.py workloads)
        t0 = time.time()
        cur.execute("SELECT count(*), sum(v), min(v), max(v) FROM copy_t"); cur.fetchone()
        res["scan_agg_s"] = round(time.time() - t0, 3)
        t0 = time.time()
        cur.execute("SELECT k, count(*), sum(v) FROM copy_t GROUP BY k ORDER BY k"); cur.fetchall()
        res["groupby_s"] = round(time.time() - t0, 3)
        c.close()
    finally:
        stop(proc)
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--new-bin", required=True)
    ap.add_argument("--old-bin", required=True)
    ap.add_argument("--work-dir", type=Path, required=True)
    ap.add_argument("--order", choices=["AB", "BA"], default="AB")
    ap.add_argument("--rep", type=int, default=1)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    wd = a.work_dir
    wd.mkdir(parents=True, exist_ok=True)
    copydir = wd / "copy"
    copydir.mkdir(parents=True, exist_ok=True)
    csv = copydir / "bulk.csv"
    gen_csv(csv)
    pairs = [("new", Path(a.new_bin), 21640), ("old", Path(a.old_bin), 21641)]
    if a.order == "BA":
        pairs.reverse()
    out = {"order": a.order, "rep": a.rep, "new": str(a.new_bin), "old": str(a.old_bin), "res": {}}
    for label, binpath, port in pairs:
        print(f"bench {a.order} rep={a.rep} {label} {binpath}", flush=True)
        out["res"][label] = bench_one(label, binpath, port, wd, csv,
                                      transactional=(label == "new"))
    Path(a.out).write_text(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
