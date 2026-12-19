#!/usr/bin/env python3
"""Round-10 speed re-measure: laptop, release builds, 7 A/B alternations,
>=5 s per measurement. Run EACH invocation under ~/bench/run/quiet.

Usage: python3 timing10.py WORKLOAD [--rounds 7] [--role]
Workloads: single executemany multirow copy point agg txupdate txdelete.
"""
import json, os, statistics, subprocess, sys, time
import psycopg

L = os.path.expanduser("~/bench/wt-fix-roles7-lap10")
RUN = "/dev/shm/roles10-run"
BIN = {9: L + "/bin-branch/esuyo-server", "m": L + "/bin-main/esuyo-server"}
PW = "Role10!Passw0rd1"
BOOT = "bootpw"
NROWS = 1_000_000
PORTS = {9: 21880, "m": 21881}
MIN_OPS = dict(single=100_000, executemany=200_000, multirow=7000,
               copy=10, point=4_000, agg=20, txupdate=20000, txdelete=20000, txinsert=20000, txtruncate=20000)
MIN_SEC = 5.0
ROLE = "bench10"


def conn(port, user="esuyo", pw=BOOT):
    return psycopg.connect(host="127.0.0.1", port=port, user=user, password=pw,
                           dbname="esuyo", autocommit=True, connect_timeout=10)


def start(kind):
    port = PORTS[kind]
    dd = RUN + "/dd" + str(kind)
    os.makedirs(dd, exist_ok=True)
    pwf = RUN + "/pw"
    open(pwf, "w").write(BOOT)
    log = open(RUN + "/srv%s.log" % kind, "ab")
    p = subprocess.Popen(["timeout", "900", BIN[kind], "--data-dir", dd,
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
    try: p.wait(timeout=10)
    except Exception: p.kill()
    log.close()


def preload(port, role_mode):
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
    if role_mode:
        try: cur.execute("DROP ROLE IF EXISTS " + ROLE)
        except Exception: pass
        cur.execute(f"CREATE ROLE {ROLE} LOGIN PASSWORD '{PW}'")
        cur.execute(f"GRANT ALL ON tm, tm2 TO {ROLE}")
    c.close()


def work_single(c, base):
    cur = c.cursor(); n = MIN_OPS["single"]; t0 = time.time()
    for i in range(n):
        cur.execute("INSERT INTO tm2 VALUES (%s, %s)", (base + i, "x"))
    return time.time() - t0, n


def work_executemany(c, base):
    cur = c.cursor(); n = MIN_OPS["executemany"]; t0 = time.time()
    for b in range(n // 1000):
        rows = [(base + b * 1000 + j, "x") for j in range(1000)]
        cur.executemany("INSERT INTO tm2 VALUES (%s, %s)", rows)
    return time.time() - t0, n


def work_multirow(c, base):
    cur = c.cursor(); batches = MIN_OPS["multirow"]; t0 = time.time()
    for b in range(batches):
        vals = ",".join("(%d,'x')" % (base + b * 1000 + j) for j in range(1000))
        cur.execute("INSERT INTO tm2 VALUES " + vals)
    return time.time() - t0, batches * 1000


def work_copy(c, base):
    cur = c.cursor(); t0 = time.time()
    for b in range(MIN_OPS["copy"]):
        with cur.copy("COPY tm2 FROM STDIN") as cp:
            for i in range(NROWS):
                cp.write_row((base + b * NROWS + i, "y"))
    return time.time() - t0, MIN_OPS["copy"] * NROWS


def work_point(c, base):
    cur = c.cursor(); n = MIN_OPS["point"]; t0 = time.time()
    for j in range(n):
        cur.execute("SELECT a FROM tm WHERE a = %s", ((base + j) % NROWS,))
        cur.fetchone()
    return time.time() - t0, n


def work_agg(c, base):
    cur = c.cursor(); n = MIN_OPS["agg"]; t0 = time.time()
    for _ in range(n):
        cur.execute("SELECT count(*), sum(a), min(b), max(b) FROM tm")
        cur.fetchone()
    return time.time() - t0, n


def work_txupdate(c, base):
    cur = c.cursor(); n = MIN_OPS["txupdate"]; t0 = time.time()
    for b in range(n):
        cur.execute("BEGIN")
        cur.execute("UPDATE tm2 SET b='u' WHERE a=%s", (base + b,))
        cur.execute("COMMIT")
    return time.time() - t0, n


def work_txdelete(c, base):
    cur = c.cursor(); n = MIN_OPS["txdelete"]; t0 = time.time()
    for b in range(n):
        cur.execute("BEGIN")
        cur.execute("DELETE FROM tm2 WHERE a=%s", (base + b,))
        cur.execute("COMMIT")
    return time.time() - t0, n


def work_txinsert(c, base):
    cur = c.cursor(); n = MIN_OPS["txinsert"]; t0 = time.time()
    for b in range(n):
        cur.execute("BEGIN")
        cur.execute("INSERT INTO tm2 VALUES (%s, 'x')", (base + b,))
        cur.execute("COMMIT")
    return time.time() - t0, n


def work_txtruncate(c, base):
    cur = c.cursor(); n = MIN_OPS["txtruncate"]; t0 = time.time()
    for b in range(n):
        cur.execute("BEGIN")
        cur.execute("INSERT INTO tm2 VALUES (%s, 'x')", (base + b,))
        cur.execute("TRUNCATE tm2")
        cur.execute("COMMIT")
    return time.time() - t0, n


WORK = dict(single=work_single, executemany=work_executemany, multirow=work_multirow,
            copy=work_copy, point=work_point, agg=work_agg,
            txupdate=work_txupdate, txdelete=work_txdelete,
            txinsert=work_txinsert, txtruncate=work_txtruncate)


def main():
    wl = sys.argv[1]
    rounds = 7
    role_mode = "--role" in sys.argv
    os.makedirs(RUN, exist_ok=True)
    suffix = "_role" if role_mode else ""
    out = os.path.join(RUN, "timing10_%s%s.json" % (wl, suffix))
    procs = []
    res = {"branch": [], "main": []}
    user, pw = (ROLE, PW) if role_mode else ("esuyo", BOOT)
    try:
        p9, l9 = start(9); procs.append((p9, l9))
        pm, lm = start("m"); procs.append((pm, lm))
        preload(PORTS[9], role_mode); preload(PORTS["m"], role_mode)
        for r in range(rounds):
            order = [(9, "branch"), ("m", "main")] if r % 2 == 0 else [("m", "main"), (9, "branch")]
            for kind, name in order:
                port = PORTS[kind]
                sc = conn(port, user, pw)
                sc.cursor().execute("DELETE FROM tm2"); sc.close()
                c = conn(port, user, pw)
                try:
                    dt, n = WORK[wl](c, 10_000_000 + r * 1_000_000)
                    res[name].append(round(dt, 3))
                    with open(out, "w") as f:
                        json.dump({"workload": wl, "role": role_mode, "seconds": res,
                                   "ops_note": MIN_OPS}, f, indent=1)
                    print("round%d %s %s %.3fs n=%d" % (r, name, wl, dt, n), flush=True)
                finally:
                    c.close()
    finally:
        for p, log in procs: stop(p, log)
    mb, mm = statistics.median(res["branch"]), statistics.median(res["main"])
    print("RESULT %s%s branch=%.3f main=%.3f delta=%+.1f%%" %
          (wl, "_role" if role_mode else "", mb, mm, (mb / mm - 1) * 100), flush=True)

if __name__ == "__main__":
    main()
