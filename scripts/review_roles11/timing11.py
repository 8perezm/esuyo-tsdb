#!/usr/bin/env python3
"""R11 speed: 7 A/B alternations, >=5 s per measurement, under ~/bench/run/quiet.

usage: python3 timing11.py WORKLOAD [--control]
Workloads: txdelete txupdate txinsert txtruncate single executemany multirow
copy point agg.  Each measurement repeats the prescribed workload batch until
>=5 s has elapsed; the reported seconds are normalised to a fixed op count.
"""
import json, os, statistics, subprocess, sys, time
import psycopg

L = os.path.expanduser("~/bench/wt-review-roles10")
RUN = "/dev/shm/roles11-run"
BIN = {9: L + "/src/target/release/esuyo-server",
       "m": L + "/main-src/target/release/esuyo-server"}
PORTS = {9: 22380, "m": 22381}
BOOT = "bootpw"
NROWS = 1_000_000
STD = dict(single=100_000, executemany=100_000, multirow=7_000, copy=1_000_000,
           point=20_000, agg=20, txupdate=20_000, txdelete=20_000,
           txinsert=2_000, txtruncate=20_000)
BATCH = dict(single=50_000, executemany=100_000, multirow=1_000, copy=1_000_000,
             point=20_000, agg=20, txupdate=20_000, txdelete=20_000,
             txinsert=2_000, txtruncate=20_000)
MIN_SEC = 5.0
ROUNDS = 7


def conn(port):
    return psycopg.connect(host="127.0.0.1", port=port, user="esuyo", password=BOOT,
                           dbname="esuyo", autocommit=True, connect_timeout=10)


def start(kind, control):
    port = PORTS[kind]
    binary = BIN["m"] if control else BIN[kind]
    dd = RUN + "/dd" + str(kind) + ("ctl" if control else "")
    os.makedirs(dd, exist_ok=True)
    pwf = RUN + "/pw"; open(pwf, "w").write(BOOT)
    log = open(RUN + "/srv%s.log" % kind, "ab")
    p = subprocess.Popen(["timeout", "900", binary, "--data-dir", dd,
                          "--listen", "127.0.0.1:%d" % port,
                          "--auth", "scram", "--user", "esuyo",
                          "--password-file", pwf, "--repl-listen", "off"],
                         stdout=log, stderr=subprocess.STDOUT)
    end = time.time() + 40
    while time.time() < end:
        try:
            conn(port).close(); return p, log
        except Exception:
            if p.poll() is not None:
                raise RuntimeError("%s died rc=%s" % (kind, p.returncode))
            time.sleep(0.15)
    raise RuntimeError("%s never started" % kind)


def stop(p, log):
    p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()
    log.close()


def preload(port):
    c = conn(port); cur = c.cursor()
    for t in ("tm", "tm2"):
        cur.execute("DROP TABLE IF EXISTS " + t)
        cur.execute("CREATE TABLE %s (a LONG, b TEXT)" % t)
    t0 = time.time()
    with cur.copy("COPY tm FROM STDIN") as cp:
        for i in range(NROWS):
            cp.write_row((i, "v%d" % (i % 1000)))
    print("preload %d %.1fs" % (port, time.time() - t0), flush=True)
    c.close()


def batch_single(c, b):
    cur = c.cursor(); n = BATCH["single"]; t0 = time.time()
    for i in range(n):
        cur.execute("INSERT INTO tm2 VALUES (%s, %s)", (b + i, "x"))
    return time.time() - t0, n


def batch_executemany(c, b):
    cur = c.cursor(); n = BATCH["executemany"]; t0 = time.time()
    for k in range(n // 1000):
        cur.executemany("INSERT INTO tm2 VALUES (%s, %s)",
                        [(b + k * 1000 + j, "x") for j in range(1000)])
    return time.time() - t0, n


def batch_multirow(c, b):
    cur = c.cursor(); batches = BATCH["multirow"] // 1000; t0 = time.time()
    for k in range(batches):
        vals = ",".join("(%d,'x')" % (b + k * 1000 + j) for j in range(1000))
        cur.execute("INSERT INTO tm2 VALUES " + vals)
    return time.time() - t0, batches * 1000


def batch_copy(c, b):
    cur = c.cursor(); t0 = time.time()
    with cur.copy("COPY tm2 FROM STDIN") as cp:
        for i in range(BATCH["copy"]):
            cp.write_row((b + i, "y"))
    return time.time() - t0, BATCH["copy"]


def batch_point(c, b):
    cur = c.cursor(); n = BATCH["point"]; t0 = time.time()
    for j in range(n):
        cur.execute("SELECT a FROM tm WHERE a = %s", ((b + j) % NROWS,))
        cur.fetchone()
    return time.time() - t0, n


def batch_agg(c, b):
    cur = c.cursor(); n = BATCH["agg"]; t0 = time.time()
    for _ in range(n):
        cur.execute("SELECT count(*), sum(a), min(b), max(b) FROM tm")
        cur.fetchone()
    return time.time() - t0, n


def tx(c, b, verb):
    cur = c.cursor(); n = BATCH[verb]; t0 = time.time()
    for j in range(n):
        cur.execute("BEGIN")
        if verb == "txupdate": cur.execute("UPDATE tm2 SET b='u' WHERE a=%s", (b + j,))
        elif verb == "txdelete": cur.execute("DELETE FROM tm2 WHERE a=%s", (b + j,))
        elif verb == "txinsert": cur.execute("INSERT INTO tm2 VALUES (%s,'x')", (b + j,))
        elif verb == "txtruncate":
            cur.execute("INSERT INTO tm2 VALUES (%s,'x')", (b + j,))
            cur.execute("TRUNCATE tm2")
        cur.execute("COMMIT")
    return time.time() - t0, n


WORK = dict(single=batch_single, executemany=batch_executemany, multirow=batch_multirow,
            copy=batch_copy, point=batch_point, agg=batch_agg,
            txupdate=lambda c, b: tx(c, b, "txupdate"),
            txdelete=lambda c, b: tx(c, b, "txdelete"),
            txinsert=lambda c, b: tx(c, b, "txinsert"),
            txtruncate=lambda c, b: tx(c, b, "txtruncate"))


def measure(wl, port, seed):
    c = conn(port); c.cursor().execute("DELETE FROM tm2"); c.close()
    c = conn(port)
    dt = 0.0; n = 0; k = 0
    try:
        while dt < MIN_SEC:
            d, m = WORK[wl](c, seed + k * 1_000_000)
            dt += d; n += m; k += 1
    finally:
        c.close()
    return dt, n, round(dt / n * STD[wl], 5)


def main():
    wl = sys.argv[1]
    control = "--control" in sys.argv
    load0 = os.getloadavg()[0]
    if load0 >= 2.0:
        print("ABORT load1=%.2f >= 2 at start" % load0, flush=True)
        sys.exit(2)
    print("START load1=%.2f" % load0, flush=True)
    os.makedirs(RUN, exist_ok=True)
    tag = wl + ("_control" if control else "")
    out = RUN + "/timing11_%s.json" % tag
    procs = []
    res = {"A": [], "B": []}
    try:
        p9, l9 = start(9, control); procs.append((p9, l9))
        pm, lm = start("m", control); procs.append((pm, lm))
        preload(PORTS[9]); preload(PORTS["m"])
        for r in range(ROUNDS):
            order = [(9, "A"), ("m", "B")] if r % 2 == 0 else [("m", "B"), (9, "A")]
            for kind, name in order:
                dt, n, sec = measure(wl, PORTS[kind], 10_000_000 + r * 100_000)
                res[name].append(sec)
                json.dump(dict(workload=wl, control=control, rounds=res, std=STD[wl]),
                          open(out, "w"), indent=1)
                print("r%d %s %s raw=%.2fs n=%d std_sec=%.3f load=%s" %
                      (r, name, wl, dt, n, sec, os.getloadavg()[0]), flush=True)
    finally:
        for p, log in procs: stop(p, log)
    ma, mb = statistics.median(res["A"]), statistics.median(res["B"])
    print("RESULT %s%s A=%.3f B=%.3f delta=%+.2f%%" %
          (tag, "" if not control else " (main/main)", ma, mb, (ma / mb - 1) * 100), flush=True)


if __name__ == "__main__":
    main()
