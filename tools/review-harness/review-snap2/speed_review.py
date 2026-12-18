#!/usr/bin/env python3
"""review-snap2 speed A/B vs pristine-main-f534fec (laptop, under quiet).

Records fixed-count seconds AND throughput for every workload (throughput
alone can hide a per-row regression). Each run refuses to start when
load1 > 2; the load is recorded. A run is >=5 s in total.

Usage (laptop, repeat under quiet in <=10-minute chunks):
  quiet python3 speed_review.py --branch-bin B --main-bin M \
      --out speed.jsonl --seq branch,main,branch
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

PG = 23870


def load1():
    return float(os.getloadavg()[0])


def start_server(binpath, datadir):
    shutil.rmtree(datadir, ignore_errors=True)
    os.makedirs(datadir)
    log = open(datadir + ".log", "ab")
    p = subprocess.Popen([binpath, "--data-dir", datadir, "--listen", f"127.0.0.1:{PG}",
                          "--auth", "trust"], stdout=log, stderr=subprocess.STDOUT,
                         start_new_session=True)
    t0 = time.time()
    while time.time() - t0 < 60:
        try:
            with psycopg.connect(f"host=127.0.0.1 port={PG} user=esuyo dbname=esuyo",
                                 connect_timeout=2) as c:
                c.execute("SELECT 1")
            return p
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("server did not come up")


def stop_server(p):
    if p and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            p.wait(timeout=15)
        except Exception:
            try:
                os.killpg(os.getpgid(p.pid), 9)
            except Exception:
                pass


def timed(fn, count):
    t0 = time.time()
    fn()
    return count, time.time() - t0


def bench(conn):
    out = {}
    conn.execute("CREATE TABLE s (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty BIGINT)")
    conn.execute("CREATE TABLE b (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty BIGINT)")

    def single():
        for n in range(20000):
            conn.execute("INSERT INTO s VALUES (%s,%s,%s,%s)",
                         ("2026-12-11 10:00:00", f"S{n%100}", 1.5, n))
    out["single_20k"] = timed(single, 20000)

    def multi():
        for _ in range(7):
            vals = ",".join(f"('2026-12-11 10:00:00','S{j%100}',1.5,{j})" for j in range(1000))
            conn.execute(f"INSERT INTO b VALUES {vals}")
    out["multi_7k"] = timed(multi, 7000)

    def emany():
        rows = [("2026-12-11 10:00:00", f"S{i%100}", 1.5, i) for i in range(100000)]
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO b VALUES (%s,%s,%s,%s)", rows)
    out["executemany_100k"] = timed(emany, 100000)

    block = "".join(f"2026-12-11 10:00:00\tS{i%100}\t1.5\t{i}\n" for i in range(1_000_000))

    def copy1m():
        with conn.cursor() as cur:
            with cur.copy("COPY b FROM STDIN") as cp:
                cp.write(block)
    out["copy_1m"] = timed(copy1m, 1_000_000)

    def update():
        conn.execute("UPDATE b SET px = px + 1 WHERE qty >= 0 AND qty < 100000")
    out["update_100k"] = timed(update, 100000)

    for kind in ("simple", "extended"):
        def sel(kind=kind):
            for _ in range(20000):
                if kind == "simple":
                    conn.execute("SELECT px FROM b WHERE qty = 500000").fetchone()
                else:
                    conn.execute("SELECT px FROM b WHERE qty = %s", (500000,)).fetchone()
        out[f"select_{kind}_20k"] = timed(sel, 20000)

    def sample():
        for _ in range(10):
            conn.execute("SELECT ts, avg(px) FROM b SAMPLE BY 1h").fetchall()
    out["sample_by_10"] = timed(sample, 10)
    return out


def one_run(label, binpath, idx, out_f):
    ld = load1()
    rec = {"run": idx, "label": label, "load1_start": round(ld, 2)}
    print(f"RUN {idx} {label} load1={ld:.2f}", flush=True)
    if ld > 2.0:
        rec["error"] = "load above 2 at run start"
        out_f.write(json.dumps(rec) + "\n")
        out_f.flush()
        return
    datadir = f"/dev/shm/snap2-review-ab-{label}-{idx}"
    p = start_server(binpath, datadir)
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PG} user=esuyo dbname=esuyo",
                             autocommit=True, connect_timeout=10) as conn:
            res = bench(conn)
    finally:
        stop_server(p)
    total = sum(s for _, s in res.values())
    rec["total_seconds"] = round(total, 3)
    for wl, (count, secs) in res.items():
        r = dict(rec)
        r.update({"workload": wl, "count": count, "seconds": round(secs, 3),
                  "throughput": round(count / secs, 1)})
        out_f.write(json.dumps(r) + "\n")
        out_f.flush()
        print(f"  {wl}: {count} in {secs:.2f}s = {count/secs:.0f}/s", flush=True)
    shutil.rmtree(datadir, ignore_errors=True)
    try:
        os.remove(datadir + ".log")
    except OSError:
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--branch-bin", required=True)
    ap.add_argument("--main-bin", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--seq", required=True, help="comma-separated branch/main labels")
    ap.add_argument("--start", type=int, default=0)
    a = ap.parse_args()
    bins = {"branch": a.branch_bin, "main": a.main_bin}
    with open(a.out, "a") as out_f:
        for i, label in enumerate(a.seq.split(",")):
            one_run(label, bins[label], a.start + i, out_f)
    print("SPEED_CHUNK_DONE", flush=True)


if __name__ == "__main__":
    main()
