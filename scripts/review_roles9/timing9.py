#!/usr/bin/env python3
"""Round-9 independent speed measurement: laptop, quiet, release builds.

Usage: python3 timing9.py WORKLOAD [--rounds 7]
Workloads: single, executemany, multirow, copy, point, agg.
Each measurement runs >=5 s and at least the documented minimum op count.
Two servers (this branch 22141, main 22142) are alternated A/B,B,A...
"""
import json, os, statistics, subprocess, sys, time
import psycopg

L = os.path.expanduser("~/bench/wt-review-roles9-lap")
RUN = "/dev/shm/roles9-run"
BIN9 = L + "/bin-roles9/esuyo-server"
BINM = L + "/bin-main9/esuyo-server"
PW = "Role9!Passw0rd1"
BOOT = "bootpw"
NROWS = 1_000_000
PORTS = {9: 22141, "m": 22142}
# Fixed op counts calibrated so each measurement runs >=5 s on main.
# Prescribed round-9 workloads scaled up where needed (50k single-row
# INSERT took ~3.3 s here, so 100k is used; 100x1000 multi-row took
# ~0.1 s, so 5000 batches x 1000 rows is used).
MIN_OPS = dict(single=100_000, executemany=200_000, multirow=5000,
               copy=10, point=4_000, agg=20)   # copy: 10 x 1M rows
MIN_SEC = 5.0


def conn(port, user="esuyo", pw=BOOT):
    return psycopg.connect(host="127.0.0.1", port=port, user=user, password=pw,
                           dbname="esuyo", autocommit=True, connect_timeout=10)


def start(kind):
    port = PORTS[kind]
    binp = BIN9 if kind == 9 else BINM
    dd = RUN + "/dd" + str(kind)
    os.makedirs(dd, exist_ok=True)
    pwf = RUN + "/pw"
    open(pwf, "w").write(BOOT)
    log = open(RUN + "/srv%s.log" % kind, "ab")
    p = subprocess.Popen(["timeout", "900", binp, "--data-dir", dd,
                          "--listen", "127.0.0.1:%d" % port,
                          "--auth", "scram", "--user", "esuyo",
                          "--password-file", pwf], stdout=log, stderr=subprocess.STDOUT)
    end = time.time() + 40
    while time.time() < end:
        try:
            conn(port).close()
            return p, log
        except Exception:
            if p.poll() is not None:
                raise RuntimeError("%s server died rc=%s" % (kind, p.returncode))
            time.sleep(0.15)
    raise RuntimeError("%s never started" % kind)


def stop(p, log):
    p.terminate()
    try:
        p.wait(timeout=10)
    except Exception:
        p.kill()
    log.close()


def preload(port):
    c = conn(port)
    cur = c.cursor()
    cur.execute("DROP TABLE IF EXISTS tm CASCADE")
    cur.execute("DROP TABLE IF EXISTS tm2 CASCADE")
    cur.execute("CREATE TABLE tm (a LONG, b TEXT)")
    cur.execute("CREATE TABLE tm2 (a LONG, b TEXT)")
    t0 = time.time()
    with cur.copy("COPY tm FROM STDIN") as cp:
        for i in range(NROWS):
            cp.write_row((i, "v%d" % (i % 1000)))
    print("preload port=%d %.1fs" % (port, time.time() - t0), flush=True)
    c.close()


def work_single(c, base):
    cur = c.cursor()
    n = MIN_OPS["single"]
    t0 = time.time()
    for i in range(n):
        cur.execute("INSERT INTO tm2 VALUES (%s, %s)", (base + i, "x"))
    return time.time() - t0, n


def work_executemany(c, base):
    cur = c.cursor()
    n = MIN_OPS["executemany"]
    t0 = time.time()
    for b in range(n // 1000):
        rows = [(base + b * 1000 + j, "x") for j in range(1000)]
        cur.executemany("INSERT INTO tm2 VALUES (%s, %s)", rows)
    return time.time() - t0, n


def work_multirow(c, base):
    cur = c.cursor()
    batches = MIN_OPS["multirow"]
    t0 = time.time()
    for b in range(batches):
        vals = ",".join("(%d,'x')" % (base + b * 1000 + j) for j in range(1000))
        cur.execute("INSERT INTO tm2 VALUES " + vals)
    return time.time() - t0, batches * 1000


def work_copy(c, base):
    cur = c.cursor()
    t0 = time.time()
    for b in range(MIN_OPS["copy"]):
        with cur.copy("COPY tm2 FROM STDIN") as cp:
            for i in range(NROWS):
                cp.write_row((base + b * NROWS + i, "y"))
    return time.time() - t0, MIN_OPS["copy"] * NROWS


def work_point(c, base):
    cur = c.cursor()
    n = MIN_OPS["point"]
    t0 = time.time()
    for j in range(n):
        cur.execute("SELECT a FROM tm WHERE a = %s", ((base + j) % NROWS,))
        cur.fetchone()
    return time.time() - t0, n


def work_agg(c, base):
    cur = c.cursor()
    n = MIN_OPS["agg"]
    t0 = time.time()
    for _ in range(n):
        cur.execute("SELECT count(*), sum(a), min(b), max(b) FROM tm")
        cur.fetchone()
    return time.time() - t0, n


WORK = dict(single=work_single, executemany=work_executemany, multirow=work_multirow,
            copy=work_copy, point=work_point, agg=work_agg)


def main():
    wl = sys.argv[1]
    rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 7
    os.makedirs(RUN, exist_ok=True)
    out = os.path.join(RUN, "timing9_%s.json" % wl)
    procs = []
    res = {"branch": [], "main": []}
    try:
        p9, l9 = start(9)
        procs.append((p9, l9))
        pm, lm = start("m")
        procs.append((pm, lm))
        preload(PORTS[9]); preload(PORTS["m"])
        for r in range(rounds):
            order = [(9, "branch"), ("m", "main")] if r % 2 == 0 else [("m", "main"), (9, "branch")]
            for kind, name in order:
                port = PORTS[kind]
                sc = conn(port)
                sc.cursor().execute("DELETE FROM tm2")
                sc.close()
                c = conn(port)
                try:
                    dt, n = WORK[wl](c, 10_000_000 + r * 1_000_000)
                    res[name].append(round(dt, 3))
                    with open(out, "w") as f:
                        json.dump({"workload": wl, "seconds": res, "ops_note": MIN_OPS}, f, indent=1)
                    print("round%d %s %s %.3fs n=%d" % (r, name, wl, dt, n), flush=True)
                finally:
                    c.close()
    finally:
        for p, log in procs:
            stop(p, log)
    mb, mm = statistics.median(res["branch"]), statistics.median(res["main"])
    print("RESULT %s branch=%.3f main=%.3f delta=%+.1f%%" %
          (wl, mb, mm, (mb / mm - 1) * 100), flush=True)
    print("JSON", out, flush=True)


if __name__ == "__main__":
    main()
