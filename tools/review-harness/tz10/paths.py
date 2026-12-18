#!/usr/bin/env python3
"""tz10 fixed-count A/B per funnel path (laptop, port 23742).

One invocation per binary per workload: preloads untimed, then times a
FIXED number of units and prints one JSON record {workload, label, seq,
seconds, units, units_per_sec, load_start, load_end}. Fixed-count is the
metric that exposes per-row cost (review-tz9 F1); units/sec is the
throughput view of the same run.
"""
import json, os, shutil, subprocess, sys, time
from datetime import datetime, timedelta, timezone
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

BIN = sys.argv[1]; LABEL = sys.argv[2]; SEQ = int(sys.argv[3]); W = sys.argv[4]
PORT = 23742
BASE = datetime(2024, 1, 1, tzinfo=timezone.utc)


def load1(): return float(open("/proc/loadavg").read().split()[0])


def wait_load():
    t0 = time.time()
    while load1() >= 2.0 and time.time() - t0 < 600: time.sleep(10)
    return load1()


def ts_at(i): return (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S+00")
def wall_at(i): return (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S")
def preload_upd(cur, n=200000):
    cur.execute("DROP TABLE IF EXISTS upd")
    cur.execute("CREATE TABLE upd(id long, ts timestamptz, tz2 timestamptz)")
    for b0 in range(0, n, 5000):
        vals = ", ".join("(%d,TIMESTAMPTZ '%s',NULL)" %
                         (i, ts_at(i)) for i in range(b0, min(b0 + 5000, n)))
        cur.execute("INSERT INTO upd VALUES " + vals)


def w_upd_const(cur):
    preload_upd(cur)
    cur.execute("SET TIME ZONE 'America/New_York'")
    t0 = time.time()
    for _ in range(60):
        cur.execute("UPDATE upd SET tz2 = TIMESTAMP '2024-06-15 12:00:00'")
    return time.time() - t0, 60 * 200000


def w_upd_varying(cur):
    preload_upd(cur)
    cur.execute("SET TIME ZONE 'America/New_York'")
    t0 = time.time()
    for _ in range(60):
        cur.execute("UPDATE upd SET tz2 = ts")
    return time.time() - t0, 60 * 200000


def w_ins_select(cur):
    preload_upd(cur)
    cur.execute("DROP TABLE IF EXISTS dst")
    cur.execute("CREATE TABLE dst(id long, ts timestamptz, tz2 timestamptz)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    t0 = time.time()
    for _ in range(10):
        cur.execute("INSERT INTO dst SELECT id, ts, TIMESTAMP '2024-06-15 12:00:00' FROM upd")
    return time.time() - t0, 10 * 200000


def w_upsert(cur):
    preload_upd(cur)
    cur.execute("DROP TABLE IF EXISTS up")
    cur.execute("CREATE TABLE up(id long primary key, ts timestamptz, tz2 timestamptz)")
    cur.execute("INSERT INTO up SELECT id, ts, tz2 FROM upd")
    cur.execute("SET TIME ZONE 'America/New_York'")
    # tz10: 30 reps exceeded the quiet wrapper's 600 s cap on this
    # machine (seq1 rc=124); fixed count reduced to 3 reps (600k units).
    t0 = time.time()
    for _ in range(3):
        cur.execute("INSERT INTO up SELECT id, ts, TIMESTAMP '2024-06-15 12:00:00' FROM upd "
                    "ON CONFLICT (id) DO UPDATE SET tz2 = TIMESTAMP '2024-06-15 12:00:00'")
    return time.time() - t0, 3 * 200000


def w_execmany(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    rows = [(BASE + timedelta(seconds=i), float(i)) for i in range(100000)]
    t0 = time.time()
    for _ in range(10):
        cur.executemany("INSERT INTO ins VALUES (%s,%s)", rows)
    return time.time() - t0, 10 * 100000


def w_copy(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    payload = ("\n".join("%s\t%s" % (ts_at(i), float(i % 1000)) for i in range(1000000)) + "\n").encode()
    t0 = time.time()
    for _ in range(2):
        with cur.copy("COPY ins FROM STDIN") as cp:
            cp.write(payload)
    return time.time() - t0, 2 * 1000000


def w_delete(cur):
    preload_upd(cur)
    cur.execute("DROP TABLE IF EXISTS bkp")
    cur.execute("CREATE TABLE bkp(id long, ts timestamptz, tz2 timestamptz)")
    cur.execute("INSERT INTO bkp SELECT * FROM upd")
    cur.execute("SET TIME ZONE 'America/New_York'")
    cutoff = (BASE + timedelta(seconds=100000)).strftime("%Y-%m-%d %H:%M:%S+00")
    el = 0.0
    for _ in range(10):
        t0 = time.time()
        cur.execute("DELETE FROM upd WHERE ts < TIMESTAMPTZ '%s'" % cutoff)
        el += time.time() - t0
        cur.execute("INSERT INTO upd SELECT * FROM bkp WHERE id < 100000")
    return el, 10 * 100000


def w_alter_fill(cur):
    preload_upd(cur)
    cur.execute("SET TIME ZONE 'America/New_York'")
    el = 0.0
    for _ in range(8):
        t0 = time.time()
        cur.execute("ALTER TABLE upd ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'")
        el += time.time() - t0
        cur.execute("ALTER TABLE upd DROP COLUMN zz")
    return el, 8 * 200000


def w_single_plain(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    stmts = ["INSERT INTO ins VALUES (TIMESTAMP '%s',%s)" % (wall_at(i), float(i))
             for i in range(20000)]
    t0 = time.time()
    for s in stmts:
        cur.execute(s)
    return time.time() - t0, 20000


def w_ins_plain_multi(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    stmts = []
    for b in range(200):
        vals = ",".join("(TIMESTAMP '%s',%s)" % (wall_at(b * 1000 + j), float(j)) for j in range(1000))
        stmts.append("INSERT INTO ins VALUES " + vals)
    t0 = time.time()
    for s in stmts:
        cur.execute(s)
    return time.time() - t0, 200 * 1000


def w_ins_tstz_multi(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    stmts = []
    for b in range(200):
        vals = ",".join("(TIMESTAMPTZ '%s',%s)" % (ts_at(b * 1000 + j), float(j)) for j in range(1000))
        stmts.append("INSERT INTO ins VALUES " + vals)
    t0 = time.time()
    for s in stmts:
        cur.execute(s)
    return time.time() - t0, 200 * 1000


WORKLOADS = {
    "upd_const": w_upd_const, "upd_varying": w_upd_varying,
    "ins_select": w_ins_select, "upsert": w_upsert, "execmany": w_execmany,
    "copy": w_copy, "delete": w_delete, "alter_fill": w_alter_fill,
    "single_plain": w_single_plain, "ins_plain_multi": w_ins_plain_multi,
    "ins_tstz_multi": w_ins_tstz_multi,
}


def main():
    l0 = wait_load()
    data = "/dev/shm/tz10-path-%s-%s%d" % (W, LABEL, SEQ)
    if os.path.exists(data): shutil.rmtree(data, ignore_errors=True)
    p = subprocess.Popen([BIN, "--data-dir", data, "--listen", "127.0.0.1:%d" % PORT,
                          "--auth", "trust", "--user", "esuyo"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        c = None
        for _ in range(240):
            time.sleep(0.1)
            if p.poll() is not None: raise RuntimeError("server died")
            try:
                c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", dbname="esuyo",
                                    autocommit=True, connect_timeout=2); break
            except Exception: pass
        if c is None: raise RuntimeError("no connect")
        cur = c.cursor()
        el, units = WORKLOADS[W](cur)
        rec = dict(workload=W, label=LABEL, seq=SEQ, seconds=round(el, 3), units=units,
                   units_per_sec=round(units / el), load_start=round(l0, 2),
                   load_end=round(load1(), 2), bin=BIN)
        print(json.dumps(rec), flush=True)
        c.close()
    finally:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()
        if os.path.exists(data): shutil.rmtree(data, ignore_errors=True)


if __name__ == "__main__": main()
