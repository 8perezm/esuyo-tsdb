#!/usr/bin/env python3
"""review-tz9 independent speed harness (laptop, run under ~/bench/run/quiet).

One workload per invocation: python3 speed9.py <workload> <branch|main> <seq>
Times until >= 8 s, checks load < 2 at start, writes one JSONL record.
Binaries come from ES_BRANCH / ES_MAIN.  Port 23740.  Data under /dev/shm.
"""
import json, os, shutil, subprocess, sys, time
from datetime import datetime, timedelta, timezone
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

PORT = int(os.environ.get("ES_PORT", "23740"))
BRANCH = os.environ.get("ES_BRANCH", os.path.expanduser("~/bench/wt-review-tz9-lap/bin/esuyo-server-branch"))
MAIN = os.environ.get("ES_MAIN", os.path.expanduser("~/bench/wt-review-tz9-lap/bin/esuyo-server-main"))
OUT = os.environ.get("SPEED_OUT", os.path.expanduser("~/bench/wt-review-tz9-lap/speed9_results.jsonl"))
BASE = datetime(2024, 1, 1, tzinfo=timezone.utc)
MINS = float(os.environ.get("RUN_SECS", "8"))


def load1():
    return float(open("/proc/loadavg").read().split()[0])


def wait_load(maxwait=600):
    t0 = time.time()
    while load1() >= 2.0 and time.time() - t0 < maxwait:
        time.sleep(10)
    return load1()


def start(binpath, tag):
    data = f"/dev/shm/tz9rev-speed-{tag}"
    if os.path.exists(data):
        shutil.rmtree(data, ignore_errors=True)
    p = subprocess.Popen([binpath, "--data-dir", data, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--user", "esuyo"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(240):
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


def ts_at(i): return (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S+00")
def wall_at(i): return (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S")


def setup_ins(cur, zone=None):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    if zone: cur.execute("SET TIME ZONE '%s'" % zone)


def setup_trades(cur, keyed=False):
    for t in ("trades", "quotes", "upd"):
        cur.execute(f"DROP TABLE IF EXISTS {t}")
    if keyed:
        cur.execute("CREATE TABLE trades(id long primary key, ts timestamptz, sym symbol, px double)")
    else:
        cur.execute("CREATE TABLE trades(ts timestamptz, sym symbol, px double)")
    cur.execute("CREATE TABLE quotes(ts timestamptz, sym symbol, bid double)")
    cur.execute("CREATE TABLE upd(id long, ts timestamptz, tz2 timestamptz)")


def copy_rows(cur, table, rows):
    with cur.copy(f"COPY {table} FROM STDIN") as cp:
        chunk = []
        for r in rows:
            chunk.append(r)
            if len(chunk) >= 10000:
                cp.write(("\n".join(chunk) + "\n").encode()); chunk = []
        if chunk: cp.write(("\n".join(chunk) + "\n").encode())


def w_single(cur, rep, off):
    for i in range(50000):
        cur.execute("INSERT INTO ins VALUES (%s,%s)", (ts_at(off + i), float(i)))
    return 50000

def w_single_plain(cur, rep, off):
    cur.execute("SET TIME ZONE 'America/New_York'")
    for i in range(50000):
        cur.execute("INSERT INTO ins VALUES (TIMESTAMP '%s',%s)" % (wall_at(off + i), float(i)))
    return 50000

def w_multi(cur, rep, off):
    for b in range(70):
        vals = ", ".join(f"(TIMESTAMPTZ '{ts_at(off+b*1000+j)}',{j})" for j in range(1000))
        cur.execute(f"INSERT INTO ins VALUES {vals}")
    return 70000

def w_execmany(cur, rep, off):
    rows = [(BASE + timedelta(seconds=off + i), float(i)) for i in range(100000)]
    cur.executemany("INSERT INTO ins VALUES (%s,%s)", rows)
    return 100000

def w_copy(cur, rep, off):
    copy_rows(cur, "ins", (f"{ts_at(off+i)}\t{i%1000}.5" for i in range(1000000)))
    return 1000000

def w_update(cur, rep, off):
    cur.execute("SET TIME ZONE 'America/New_York'")
    cur.execute("UPDATE upd SET tz2 = TIMESTAMP '2024-06-15 12:00:00'")
    return 1

def w_sample(cur, rep, off):
    cur.execute("SELECT ts, count(*), sum(px) FROM trades SAMPLE BY 1h")
    cur.fetchall(); return 1

def w_asof(cur, rep, off):
    cur.execute("SELECT count(*), sum(q.bid) FROM trades t ASOF JOIN quotes q ON (t.sym=q.sym)")
    cur.fetchall(); return 1

def w_trunc(cur, rep, off):
    cur.execute("SELECT date_trunc('hour', ts), count(*), sum(px) FROM trades GROUP BY 1")
    cur.fetchall(); return 1

def w_point(cur, rep, off):
    for i in range(20000):
        cur.execute("SELECT px FROM trades WHERE id=%s", (i * 37 % 1000000,))
        cur.fetchone()
    return 20000

def w_point_ext(cur, rep, off):
    # Extended/binary point SELECT: server-side prepared statement + bind.
    cur.execute("PREPARE p AS SELECT px FROM trades WHERE id = $1")
    for i in range(20000):
        cur.execute("EXECUTE p(%s)", (i * 37 % 1000000,))
        cur.fetchone()
    cur.execute("DEALLOCATE p")
    return 20000

def preload(cur, workload, n):
    if workload in ("single", "single_plain", "multi", "execmany", "copy"):
        setup_ins(cur, zone="America/New_York" if workload == "single_plain" else None)
        return
    if workload == "update":
        setup_trades(cur)
        for b0 in range(0, 200000, 5000):
            vals = ", ".join(f"({i},TIMESTAMPTZ '{ts_at(i)}',NULL)" for i in range(b0, min(b0+5000, 200000)))
            cur.execute(f"INSERT INTO upd VALUES {vals}")
        return
    if workload in ("sample", "asof", "trunc", "point", "point_ext"):
        setup_trades(cur, keyed=workload in ("point", "point_ext"))
        if workload in ("point", "point_ext"):
            for b0 in range(0, n, 5000):
                vals = ", ".join(f"({i},TIMESTAMPTZ '{ts_at(i)}','S{i%10}',{i%100}.5)"
                                 for i in range(b0, min(b0+5000, n)))
                cur.execute(f"INSERT INTO trades VALUES {vals}")
        else:
            copy_rows(cur, "trades", (f"{ts_at(i)}\tS{i%10}\t{i%100}.5" for i in range(n)))
        if workload == "asof":
            copy_rows(cur, "quotes", (f"{ts_at(i*10)}\tS{i%10}\t{i%50}.5" for i in range(100000)))
        return

W = {"single": (w_single, 0), "single_plain": (w_single_plain, 0),
     "multi": (w_multi, 0), "execmany": (w_execmany, 0), "copy": (w_copy, 0),
     "update": (w_update, 0), "sample": (w_sample, 1000000),
     "asof": (w_asof, 1000000), "trunc": (w_trunc, 10000000),
     "point": (w_point, 1000000), "point_ext": (w_point_ext, 1000000)}


def main():
    workload, label, seq = sys.argv[1], sys.argv[2], int(sys.argv[3])
    binpath = BRANCH if label == "branch" else MAIN
    l0 = wait_load()
    if l0 >= 2.0:
        print(json.dumps({"workload": workload, "label": label, "seq": seq, "abort": "load>=2", "load": l0})); return 2
    fn, n = W[workload]
    p, c, data = start(binpath, f"{label}{seq}")
    try:
        cur = c.cursor()
        preload(cur, workload, n)
        reps = 0; units = 0; t0 = time.time()
        while True:
            units += fn(cur, reps, reps * 3000000)
            reps += 1
            if time.time() - t0 >= MINS or reps >= 100000:
                break
        el = time.time() - t0
        rec = {"workload": workload, "label": label, "seq": seq, "seconds": round(el, 3),
               "units": units, "reps": reps, "load_start": round(l0, 2),
               "load_end": round(load1(), 2), "bin": binpath}
        print(json.dumps(rec))
        with open(OUT, "a") as f:
            f.write(json.dumps(rec) + "\n")
        return 0
    finally:
        stop(p, c, data)


if __name__ == "__main__":
    sys.exit(main())
