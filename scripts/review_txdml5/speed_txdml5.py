#!/usr/bin/env python3
"""One A/B alternation of speed-vs-main (review-txdml5), on the laptop.

Run EACH invocation under ~/bench/run/quiet, build binaries beforehand.
  PYTHONPATH=$HOME/bench/pyclient ~/bench/run/quiet python3 speed_txdml5.py \
    --new-bin <release fix> --old-bin <release main> --order new,old \
    --rep 0 --out <json>
"""
from __future__ import annotations
import argparse, csv, json, os, shutil, subprocess, time
from pathlib import Path


def start(binpath, port, data, copy_dir, log):
    data.mkdir(parents=True, exist_ok=True); copy_dir.mkdir(parents=True, exist_ok=True)
    lf = log.open("ab")
    p = subprocess.Popen([str(binpath), "--data-dir", str(data), "--listen", f"127.0.0.1:{port}",
                          "--auth", "trust", "--user", "esuyo", "--wal-sync", "batch",
                          "--copy-dir", str(copy_dir)],
                         stdout=lf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    import psycopg
    end = time.time() + 60
    while time.time() < end:
        if p.poll() is not None:
            raise RuntimeError(f"server exited rc={p.returncode} log={log}")
        try:
            c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo", dbname="esuyo",
                                connect_timeout=2, autocommit=True); c.close(); return p
        except Exception:
            time.sleep(0.15)
    raise RuntimeError("server not ready")


def stop(p):
    if p.poll() is None:
        p.terminate()
        try: p.wait(timeout=10)
        except subprocess.TimeoutExpired: p.kill(); p.wait(timeout=5)


def bench(binpath, port, work, csvpath, label):
    import psycopg
    data = work / f"data-{label}"; copy = work / f"copy-{label}"
    shutil.rmtree(data, ignore_errors=True); shutil.rmtree(copy, ignore_errors=True)
    copy.mkdir(parents=True, exist_ok=True)
    local_csv = copy / "cp.csv"
    shutil.copy(csvpath, local_csv)
    res = {}
    p = start(binpath, port, data, copy, work / f"{label}.log")
    try:
        c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo", dbname="esuyo",
                            autocommit=True, connect_timeout=5)
        cur = c.cursor()
        cur.execute("CREATE TABLE ins (id BIGINT, k BIGINT, v BIGINT)")
        cur.execute("CREATE TABLE cp (id BIGINT, k BIGINT, v BIGINT)")
        # single-row INSERT (autocommit)
        t0 = time.time()
        for i in range(2000):
            cur.execute("INSERT INTO ins VALUES (%s,%s,%s)", (i, i % 100, i))
        res["single_insert_2k_s"] = round(time.time() - t0, 3)
        # executemany batches of 1000
        rows = [(2000 + i, i % 100, i) for i in range(20000)]
        t0 = time.time()
        with c.cursor() as cx:
            for s in range(0, len(rows), 1000):
                cx.executemany("INSERT INTO ins VALUES (%s,%s,%s)", rows[s:s + 1000])
        res["executemany_20k_s"] = round(time.time() - t0, 3)
        # COPY 200k rows
        t0 = time.time()
        cur.execute(f"COPY cp FROM '{local_csv}' WITH (FORMAT csv)")
        res["copy_200k_s"] = round(time.time() - t0, 3)
        # UPDATE/DELETE inside transactions
        t0 = time.time()
        for i in range(50):
            cur.execute("BEGIN")
            cur.execute("INSERT INTO ins VALUES (%s,%s,%s)", (100000 + i, i, i))
            cur.execute("UPDATE ins SET v = v + 1 WHERE id = %s", (100000 + i,))
            cur.execute("DELETE FROM ins WHERE id = %s", (100000 + i,))
            cur.execute("COMMIT")
        res["tx_update_delete_50_s"] = round(time.time() - t0, 3)
        # point SELECT by PK
        t0 = time.time()
        for i in range(0, 200000, 40):
            cur.execute("SELECT v FROM cp WHERE id = %s", (i,)); cur.fetchone()
        res["point_select_5k_s"] = round(time.time() - t0, 3)
        c.close()
    finally:
        stop(p)
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--new-bin", type=Path, required=True)
    ap.add_argument("--old-bin", type=Path, required=True)
    ap.add_argument("--work-dir", type=Path, required=True)
    ap.add_argument("--order", default="new,old")
    ap.add_argument("--rep", type=int, default=0)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.work_dir.mkdir(parents=True, exist_ok=True)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    csvpath = a.work_dir / "copyseed" / "cp.csv"; csvpath.parent.mkdir(parents=True, exist_ok=True)
    if not csvpath.exists() or csvpath.stat().st_size < 1_000_000:
        with csvpath.open("w", newline="") as f:
            w = csv.writer(f)
            for i in range(200000):
                w.writerow((i, i % 100, i % 100000))
    order = [x.strip() for x in a.order.split(",")]
    rec = {"rep": a.rep, "order": order}
    for label in order:
        binpath = a.new_bin if label == "new" else a.old_bin
        port = 22080 if label == "new" else 22081
        rec[label] = bench(binpath, port, a.work_dir, csvpath, label)
        print(f"rep{a.rep} {label}: {rec[label]}", flush=True)
    with a.out.open("a") as f:
        f.write(json.dumps(rec) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
