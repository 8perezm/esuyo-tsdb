#!/usr/bin/env python3
"""tz8 SPEED GATE harness (run on laptop under ~/bench/run/quiet).

Usage: tz8_speed.py <workload>   (one workload, full sequence, appends
JSON lines to $TZ8_SPEED_OUT, default ~/bench/wt-tz8-lap/speed_results.jsonl)
Sequence per workload: 7 alternations main,merged,main,merged,main,merged,main
plus a main/main control pair (main,main) => 9 timed runs.
Each timed run loops its workload until >=6s elapsed (load <2 gate waited).
Binaries: $ES_MERGED, $ES_MAIN. Port 22930. Datadirs under /dev/shm, deleted.
"""
import json, os, shutil, subprocess, sys, time
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg
from datetime import datetime, timedelta, timezone

PORT = 22930
MERGED = os.environ.get("ES_MERGED", os.path.expanduser("~/bench/wt-tz8-lap/bin/esuyo-merged"))
MAIN = os.environ.get("ES_MAIN", os.path.expanduser("~/bench/wt-tz8-lap/bin/esuyo-main"))
OUT = os.environ.get("TZ8_SPEED_OUT", os.path.expanduser("~/bench/wt-tz8-lap/speed_results.jsonl"))
BASE = datetime(2024, 1, 1, tzinfo=timezone.utc)

def load1():
    return float(open("/proc/loadavg").read().split()[0])

def wait_load(maxwait=600):
    t0 = time.time()
    while load1() >= 2.0 and time.time() - t0 < maxwait:
        time.sleep(10)
    return load1()

def start(binpath, tag):
    data = f"/dev/shm/tz8speed-{tag}"
    if os.path.exists(data):
        shutil.rmtree(data)
    p = subprocess.Popen([binpath, "--data-dir", data, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--user", "esuyo"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(200):
        time.sleep(0.1)
        if p.poll() is not None:
            raise RuntimeError(f"server died {binpath}")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", dbname="esuyo",
                                autocommit=True, connect_timeout=2)
            return p, c, data
        except Exception:
            continue
    raise RuntimeError("no connect")

def stop(p, c, data):
    try: c.close()
    except Exception: pass
    p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()
    if os.path.exists(data):
        shutil.rmtree(data, ignore_errors=True)

def ts_at(i):
    return (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S+00")

def setup_ins(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
def setup_trades(cur, keyed=False):
    cur.execute("DROP TABLE IF EXISTS trades")
    cur.execute("DROP TABLE IF EXISTS quotes")
    if keyed:
        cur.execute("CREATE TABLE trades(id long primary key, ts timestamptz, sym symbol, px double)")
    else:
        cur.execute("CREATE TABLE trades(ts timestamptz, sym symbol, px double)")
    cur.execute("CREATE TABLE quotes(ts timestamptz, sym symbol, bid double)")

def copy_rows(cur, table, rows_iter, n):
    with cur.copy(f"COPY {table} FROM STDIN") as cp:
        chunk = []
        for r in rows_iter:
            chunk.append(r)
            if len(chunk) >= 10000:
                cp.write(("\n".join(chunk) + "\n").encode()); chunk = []
        if chunk:
            cp.write(("\n".join(chunk) + "\n").encode())

# ---------- workloads: each takes (cur, rep, off) and does one rep ----------
def w_single(cur, rep, off):
    n = 50000
    for i in range(n):
        cur.execute("INSERT INTO ins VALUES (%s, %s)", (ts_at(off + i), float(i)))
    return n

def w_multi(cur, rep, off):
    total = 0
    for b in range(70):
        vals = ", ".join(f"(TIMESTAMPTZ '{ts_at(off + b*1000 + j)}', {j})" for j in range(1000))
        cur.execute(f"INSERT INTO ins VALUES {vals}")
        total += 1000
    return total

def w_execmany(cur, rep, off):
    rows = [(BASE + timedelta(seconds=off + i), float(i)) for i in range(100000)]
    cur.executemany("INSERT INTO ins VALUES (%s, %s)", rows)
    return len(rows)

def w_copy(cur, rep, off):
    def gen():
        for i in range(1000000):
            yield f"{ts_at(off+i)}\t{i % 1000}.5"
    copy_rows(cur, "ins", gen(), 1000000)
    return 1000000

def w_sample(cur, rep, off):
    cur.execute("SELECT ts, count(*), sum(px) FROM trades SAMPLE BY 1h")
    rows = cur.fetchall()
    return len(rows)

def w_asof(cur, rep, off):
    cur.execute("SELECT count(*), sum(q.bid) FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)")
    cur.fetchall()
    return 1

def w_trunc(cur, rep, off):
    cur.execute("SELECT date_trunc('hour', ts), count(*), sum(px) FROM trades GROUP BY 1")
    cur.fetchall()
    return 1

def w_point(cur, rep, off):
    n = 20000
    for i in range(n):
        cur.execute("SELECT px FROM trades WHERE id = %s", (i * 37 % 1000000,))
        cur.fetchone()
    return n

def preload(cur, workload, n):
    if workload in ("copy",):
        setup_ins(cur); return
    if workload in ("single", "multi", "execmany"):
        setup_ins(cur); return
    if workload in ("sample", "asof", "trunc", "point"):
        setup_trades(cur, keyed=(workload == "point"))
        if workload == "point":
            # COPY into a keyed table is unsupported by design; preload
            # with multi-row INSERTs (untimed).
            for b0 in range(0, n, 5000):
                vals = ", ".join(f"({i}, TIMESTAMPTZ '{ts_at(i)}', 'S{i%10}', {i%100}.5)"
                                  for i in range(b0, min(b0+5000, n)))
                cur.execute(f"INSERT INTO trades VALUES {vals}")
        else:
            copy_rows(cur, "trades", (f"{ts_at(i)}\tS{i%10}\t{i%100}.5" for i in range(n)), n)
        if workload == "asof":
            copy_rows(cur, "quotes", (f"{ts_at(i*10)}\tS{i%10}\t{i%50}.5" for i in range(100000)), 100000)
        return

WORKLOADS = {
    "single": (w_single, 0, 0),
    "multi": (w_multi, 0, 0),
    "execmany": (w_execmany, 0, 0),
    "copy": (w_copy, 0, 0),
    "sample": (w_sample, 1000000, 0),
    "asof": (w_asof, 1000000, 0),
    "trunc": (w_trunc, 10000000, 0),
    "point": (w_point, 1000000, 0),
}

def timed_run(binpath, label, seq_idx, workload, fn, preload_n):
    wait_load()
    p, c, data = start(binpath, f"{label}{seq_idx}")
    cur = c.cursor()
    t_load0 = time.time()
    preload(cur, workload, preload_n)
    load_s = time.time() - t_load0
    reps = 0; units = 0; t0 = time.time()
    while True:
        u = fn(cur, reps, reps * 3000000)
        units += u; reps += 1
        el = time.time() - t0
        if el >= 6.0:
            break
        if reps >= 100000:
            break
    el = time.time() - t0
    rec = dict(workload=workload, label=label, seq=seq_idx, seconds=round(el, 3),
               reps=reps, units=units, load=round(load1(), 2), preload_s=round(load_s, 1))
    stop(p, c, data)
    print(json.dumps(rec), flush=True)
    with open(OUT, "a") as f:
        f.write(json.dumps(rec) + "\n")
    return rec

def main():
    workload = sys.argv[1]
    fn, preload_n, _ = WORKLOADS[workload]
    seq = [("main", MAIN), ("merged", MERGED), ("main", MAIN), ("merged", MERGED),
           ("main", MAIN), ("merged", MERGED), ("main", MAIN),
           ("main", MAIN), ("main", MAIN)]
    for i, (label, binpath) in enumerate(seq):
        timed_run(binpath, label, i, workload, fn, preload_n)
    return 0

if __name__ == "__main__":
    sys.exit(main())
