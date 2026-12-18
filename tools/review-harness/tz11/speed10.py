#!/usr/bin/env python3
"""review-tz10 fixed-count A/B, one invocation per binary (laptop).

Times a FIXED number of units; units/sec is the same run's throughput view.
Run each invocation under ~/bench/run/quiet.  Env: BIN, LABEL, SEQ, WORKLOAD,
OUT, PORT (default 23960).  Prints one JSON record.
"""
import json, os, shutil, subprocess, sys, time
from datetime import datetime, timedelta, timezone
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

BIN = sys.argv[1]; LABEL = sys.argv[2]; SEQ = int(sys.argv[3]); W = sys.argv[4]
PORT = int(os.environ.get("SPEED_PORT", "23740"))
OUT = os.environ.get("SPEED_OUT", os.path.expanduser("~/bench/wt-tz11-lap/speed10.jsonl"))
BASE = datetime(2024, 1, 1, tzinfo=timezone.utc)
NROWS = int(os.environ.get("ROWS", "200000"))


def load1(): return float(open("/proc/loadavg").read().split()[0])


def wait_load():
    t0 = time.time()
    while load1() >= 2.0 and time.time() - t0 < 600: time.sleep(10)
    return load1()


def ts_at(i): return (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S+00")
def wall_at(i): return (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S")


def preload(cur, n=NROWS):
    cur.execute("DROP TABLE IF EXISTS upd")
    cur.execute("CREATE TABLE upd(id long, ts timestamptz, base timestamptz, tz2 timestamptz)")
    for b0 in range(0, n, 5000):
        vals = ",".join("(%d,TIMESTAMPTZ '%s',TIMESTAMPTZ '%s',NULL)" %
                        (i, ts_at(i), ts_at((i % 7) * 3600))
                        for i in range(b0, min(b0 + 5000, n)))
        cur.execute("INSERT INTO upd VALUES " + vals)


def preload_trades(cur, n=200000):
    cur.execute("DROP TABLE IF EXISTS trades")
    cur.execute("CREATE TABLE trades(id long, sym symbol, ts timestamptz, px double)")
    with cur.copy("COPY trades FROM STDIN") as cp:
        chunk = []
        for i in range(n):
            chunk.append("%d\tS%d\t%s\t%s.5" % (i, i % 10, ts_at(i), i % 1000))
            if len(chunk) >= 10000:
                cp.write(("\n".join(chunk) + "\n").encode()); chunk = []
        if chunk: cp.write(("\n".join(chunk) + "\n").encode())


def timed(cur, fn, reps, units_each):
    t0 = time.time()
    for _ in range(reps): fn(cur)
    return time.time() - t0, reps * units_each


def w_upd_const(cur):
    preload(cur); cur.execute("SET TIME ZONE 'America/New_York'")
    return timed(cur, lambda c: c.execute("UPDATE upd SET tz2 = TIMESTAMP '2024-06-15 12:00:00'"),
                 int(os.environ.get("REPS", "60")), NROWS)


def w_upd_big(cur):
    preload(cur); cur.execute("SET TIME ZONE 'America/New_York'")
    return timed(cur, lambda c: c.execute("UPDATE upd SET tz2 = TIMESTAMP '2024-06-15 12:00:00'"),
                 int(os.environ.get("REPS", "120")), NROWS)


def w_upd_varying(cur):
    preload(cur); cur.execute("SET TIME ZONE 'America/New_York'")
    return timed(cur, lambda c: c.execute("UPDATE upd SET tz2 = base + interval '1 hour'"),
                 int(os.environ.get("REPS", "30")), NROWS)


def w_upd_nontemporal(cur):
    cur.execute("DROP TABLE IF EXISTS upd3")
    cur.execute("CREATE TABLE upd3(id long, ts timestamptz, a timestamptz, b timestamptz, c timestamptz, v double)")
    for b0 in range(0, NROWS, 5000):
        vals = ",".join("(%d,TIMESTAMPTZ '%s',TIMESTAMPTZ '%s',TIMESTAMPTZ '%s',TIMESTAMPTZ '%s',%s)" %
                        (i, ts_at(i), ts_at(i), ts_at(i), ts_at(i), float(i))
                        for i in range(b0, min(b0 + 5000, NROWS)))
        cur.execute("INSERT INTO upd3 VALUES " + vals)
    cur.execute("SET TIME ZONE 'America/New_York'")
    return timed(cur, lambda c: c.execute("UPDATE upd3 SET v = v + 1"),
                 int(os.environ.get("REPS", "60")), NROWS)


def w_ins_select(cur):
    preload(cur)
    cur.execute("DROP TABLE IF EXISTS dst")
    cur.execute("CREATE TABLE dst(id long, ts timestamptz, base timestamptz, tz2 timestamptz)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    return timed(cur, lambda c: c.execute(
        "INSERT INTO dst SELECT id, ts, base, TIMESTAMP '2024-06-15 12:00:00' FROM upd"),
        10, NROWS)


def w_upsert(cur):
    preload(cur)
    cur.execute("DROP TABLE IF EXISTS up")
    cur.execute("CREATE TABLE up(id long primary key, ts timestamptz, base timestamptz, tz2 timestamptz)")
    cur.execute("INSERT INTO up SELECT * FROM upd")
    cur.execute("SET TIME ZONE 'America/New_York'")
    def one(c):
        c.execute("INSERT INTO up SELECT id, ts, base, TIMESTAMP '2024-06-15 12:00:00' FROM upd "
                  "ON CONFLICT (id) DO UPDATE SET tz2 = TIMESTAMP '2024-06-15 12:00:00'")
    return timed(cur, one, int(os.environ.get("REPS", "5")), NROWS)


def w_execmany(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    rows = [(BASE + timedelta(seconds=i), float(i)) for i in range(100000)]
    return timed(cur, lambda c: c.executemany("INSERT INTO ins VALUES (%s,%s)", rows), 5, 100000)


def w_copy(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    payload = ("\n".join("%s\t%s" % (ts_at(i), float(i % 1000)) for i in range(1000000)) + "\n").encode()
    return _copy_timed(cur, payload)


def _copy_timed(cur, payload):
    t0 = time.time()
    for _ in range(2):
        with cur.copy("COPY ins FROM STDIN") as cp: cp.write(payload)
    return time.time() - t0, 2000000


def w_ins_tstz_multi(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    stmts = ["INSERT INTO ins VALUES " + ",".join(
        "(TIMESTAMPTZ '%s',%s)" % (ts_at(b * 1000 + j), float(j)) for j in range(1000))
        for b in range(200)]
    t0 = time.time()
    for s in stmts: cur.execute(s)
    return time.time() - t0, 200000


def w_single_tstz(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    t0 = time.time()
    for i in range(50000): cur.execute("INSERT INTO ins VALUES (TIMESTAMPTZ '%s',%s)" % (ts_at(i), float(i)))
    return time.time() - t0, 50000


def w_single_plain(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    t0 = time.time()
    for i in range(20000): cur.execute("INSERT INTO ins VALUES (TIMESTAMP '%s',%s)" % (wall_at(i), float(i)))
    return time.time() - t0, 20000


def w_point(cur):
    preload_trades(cur)
    t0 = time.time()
    for i in range(20000):
        cur.execute("SELECT px FROM trades WHERE id=%s", (i * 37 % 200000,)); cur.fetchone()
    return time.time() - t0, 20000


def w_sample(cur):
    preload_trades(cur)
    return timed(cur, lambda c: (c.execute("SELECT ts, count(*), sum(px) FROM trades SAMPLE BY 1h"), c.fetchall()),
                 200, 200)


def w_alter_fill(cur):
    preload(cur); cur.execute("SET TIME ZONE 'America/New_York'")
    el = 0.0
    for _ in range(8):
        t0 = time.time()
        cur.execute("ALTER TABLE upd ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'")
        el += time.time() - t0
        cur.execute("ALTER TABLE upd DROP COLUMN zz")
    return el, 8 * NROWS


def w_alter_using(cur):
    preload(cur); cur.execute("SET TIME ZONE 'America/New_York'")
    el = 0.0
    for _ in range(4):
        t0 = time.time()
        cur.execute("ALTER TABLE upd ALTER COLUMN tz2 TYPE timestamptz USING tz2")
        el += time.time() - t0
    return el, 4 * NROWS


def _bin_payload(n=1000000):
    # PostgreSQL binary COPY: signature, flags, header-len, rows, -1 terminator.
    # timestamptz = int64 microseconds since 2000-01-01 00:00 UTC.
    import struct
    epoch2000 = datetime(2000, 1, 1, tzinfo=timezone.utc)
    out = bytearray(b"PGCOPY\n\xff\r\n\0")
    out += struct.pack("!ii", 0, 0)
    for i in range(n):
        out += struct.pack("!h", 2)
        us = int(((BASE + timedelta(seconds=i)) - epoch2000).total_seconds() * 1000000)
        out += struct.pack("!iq", 8, us)
        out += struct.pack("!id", 8, float(i % 1000))
    out += struct.pack("!h", -1)
    return bytes(out)


def w_copybin(cur):
    cur.execute("DROP TABLE IF EXISTS ins")
    cur.execute("CREATE TABLE ins(ts timestamptz, v double)")
    cur.execute("SET TIME ZONE 'America/New_York'")
    payload = _bin_payload()
    t0 = time.time()
    for _ in range(2):
        with cur.copy("COPY ins FROM STDIN (FORMAT binary)") as cp: cp.write(payload)
    return time.time() - t0, 2000000


def w_alter_fill1m(cur):
    # Brief DO.3: zone-sensitive constant fill also at 1M existing rows.
    preload(cur, 1000000); cur.execute("SET TIME ZONE 'America/New_York'")
    el = 0.0
    for _ in range(4):
        t0 = time.time()
        cur.execute("ALTER TABLE upd ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'")
        el += time.time() - t0
        cur.execute("ALTER TABLE upd DROP COLUMN zz")
    return el, 4 * 1000000


WORKLOADS = dict(upd_const=w_upd_const, upd_big=w_upd_big, upd_varying=w_upd_varying,
                 upd_nontemporal=w_upd_nontemporal, ins_select=w_ins_select, upsert=w_upsert,
                 execmany=w_execmany, copy=w_copy, copybin=w_copybin,
                 ins_tstz_multi=w_ins_tstz_multi,
                 single_tstz=w_single_tstz, single_plain=w_single_plain, point=w_point,
                 sample=w_sample, alter_fill=w_alter_fill, alter_fill1m=w_alter_fill1m,
                 alter_using=w_alter_using)


def main():
    l0 = wait_load()
    data = "/dev/shm/tz11-%s-%s%d" % (W, LABEL, SEQ)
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
        el, units = WORKLOADS[W](c.cursor())
        rec = dict(workload=W, label=LABEL, seq=SEQ, seconds=round(el, 3), units=units,
                   units_per_sec=round(units / el), load_start=round(l0, 2),
                   load_end=round(load1(), 2), bin=BIN)
        print(json.dumps(rec), flush=True)
        with open(OUT, "a") as f: f.write(json.dumps(rec) + "\n")
        c.close()
    finally:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()
        if os.path.exists(data): shutil.rmtree(data, ignore_errors=True)


if __name__ == "__main__": main()
