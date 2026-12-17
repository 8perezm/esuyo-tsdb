#!/usr/bin/env python3
"""Roles8 timing laptop timing v2 (run under ~/bench/run/quiet).

Actors: roles8 superuser (esuyo/bootpw), roles8 reader (SELECT grant),
roles8 writer (INSERT grant), main superuser (esuyo/bootpw on the
main-branch binary). Read workloads scan the fixed 1M-row table tm:
point SELECT (WHERE a=?) x1000 (full scans), aggregate SELECT x20.
Write workloads use a scratch table tm2 emptied before each measured
run (setup untimed): multi-row INSERT 100x1000, COPY IN 200k rows.
5 alternations, rotating actor order; incremental JSON after every
measurement; medians reported at the end.
Instances on /dev/shm ports 21880 (roles7) / 21881 (main).
"""
import json, os, statistics, subprocess, time
import psycopg

ROOT = os.path.expanduser("~/bench/wt-fix-roles8-laptop")
RUN = "/dev/shm/fix-roles8-run"
PW = "Role7!Passw0rd1"
BOOT = "bootpw"
NROWS = 1_000_000

def start(binpath, port, datadir, name):
    os.makedirs(datadir, exist_ok=True)
    pwf = os.path.join(RUN, "pw.txt")
    open(pwf, "w").write(BOOT)
    log = open(os.path.join(RUN, name + ".log"), "ab")
    p = subprocess.Popen([binpath, "--data-dir", datadir, "--listen",
                          f"127.0.0.1:{port}", "--auth", "scram", "--user", "esuyo",
                          "--password-file", pwf], stdout=log, stderr=subprocess.STDOUT)
    for _ in range(300):
        try:
            psycopg.connect(host="127.0.0.1", port=port, user="esuyo", password=BOOT,
                            dbname="esuyo", connect_timeout=1).close()
            return p
        except Exception:
            if p.poll() is not None:
                raise RuntimeError(f"{name} died rc={p.returncode}")
            time.sleep(0.1)
    raise RuntimeError(f"{name} start timeout")

def stop(p):
    p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()

def conn(port, user, pw):
    return psycopg.connect(host="127.0.0.1", port=port, user=user, password=pw,
                           dbname="esuyo", autocommit=True, connect_timeout=10)

def preload(port):
    c = conn(port, "esuyo", BOOT)
    cur = c.cursor()
    cur.execute("DROP TABLE IF EXISTS tm CASCADE")
    cur.execute("DROP TABLE IF EXISTS tm2 CASCADE")
    cur.execute("CREATE TABLE tm (a LONG, b TEXT)")
    cur.execute("CREATE TABLE tm2 (a LONG, b TEXT)")
    t0 = time.time()
    with cur.copy("COPY tm FROM STDIN") as cp:
        for i in range(NROWS):
            cp.write_row((i, f"v{i % 1000}"))
    print(f"preload port={port} rows={NROWS} {time.time()-t0:.1f}s", flush=True)
    c.close()

def w_point(c):
    cur = c.cursor()
    t0 = time.time()
    for i in range(1000):
        cur.execute("SELECT a FROM tm WHERE a = %s", (i * 37 % NROWS,))
        cur.fetchone()
    return time.time() - t0

def w_agg(c):
    cur = c.cursor()
    t0 = time.time()
    for _ in range(20):
        cur.execute("SELECT count(*), sum(a), min(b), max(b) FROM tm")
        cur.fetchone()
    return time.time() - t0

def w_insert(c, base):
    cur = c.cursor()
    t0 = time.time()
    for batch in range(100):
        vals = ",".join(f"({base + batch*1000 + j},'x{j%10}')" for j in range(1000))
        cur.execute(f"INSERT INTO tm2 VALUES {vals}")
    return time.time() - t0

def w_copy(c, base):
    cur = c.cursor()
    t0 = time.time()
    with cur.copy("COPY tm2 FROM STDIN") as cp:
        for i in range(200_000):
            cp.write_row((base + i, "y"))
    return time.time() - t0

def main():
    os.makedirs(RUN, exist_ok=True)
    r7bin = os.path.join(ROOT, "bin-roles8", "esuyo-server")
    mnbin = os.path.join(ROOT, "bin-main", "esuyo-server")
    procs = []
    results = {"r7_super": {}, "r7_reader": {}, "r7_writer": {}, "main_super": {}}
    outpath = os.path.join(RUN, "timing8.json")

    def save():
        med = {a: {w: round(statistics.median(v), 3) for w, v in ws.items()}
               for a, ws in results.items()}
        with open(outpath, "w") as f:
            json.dump({"medians_s": med, "rounds": results}, f, indent=1)

    try:
        p7 = start(r7bin, 21880, os.path.join(RUN, "r7"), "r7"); procs.append(p7)
        pm = start(mnbin, 21881, os.path.join(RUN, "main"), "main"); procs.append(pm)
        preload(21880); preload(21881)
        c = conn(21880, "esuyo", BOOT)
        cur = c.cursor()
        cur.execute("DROP ROLE IF EXISTS reader8")
        cur.execute("DROP ROLE IF EXISTS writer8")
        cur.execute(f"CREATE ROLE reader8 LOGIN PASSWORD '{PW}'")
        cur.execute(f"CREATE ROLE writer8 LOGIN PASSWORD '{PW}'")
        cur.execute("GRANT SELECT ON tm TO reader8")
        cur.execute("GRANT INSERT ON tm2 TO writer8")
        c.close()

        actors = {
            "r7_super": (21880, "esuyo", BOOT, ["point", "agg", "insert", "copy"]),
            "r7_reader": (21880, "reader8", PW, ["point", "agg"]),
            "r7_writer": (21880, "writer8", PW, ["insert", "copy"]),
            "main_super": (21881, "esuyo", BOOT, ["point", "agg", "insert", "copy"]),
        }
        order = list(actors)
        for rnd in range(5):
            rot = order[rnd % len(order):] + order[:rnd % len(order)]
            for name in rot:
                port, user, pw, wls = actors[name]
                c = conn(port, user, pw)
                try:
                    for wl in wls:
                        if wl in ("insert", "copy"):
                            # reset scratch table (untimed setup) as superuser
                            sc = conn(port, "esuyo", BOOT)
                            sc.cursor().execute("DELETE FROM tm2")
                            sc.close()
                        if wl == "point": dt = w_point(c)
                        elif wl == "agg": dt = w_agg(c)
                        elif wl == "insert": dt = w_insert(c, 10_000_000 + rnd * 1_000_000)
                        else: dt = w_copy(c, 20_000_000 + rnd * 1_000_000)
                        results[name].setdefault(wl, []).append(round(dt, 3))
                        save()
                        print(f"round{rnd} {name} {wl} {dt:.3f}s", flush=True)
                finally:
                    c.close()
    finally:
        for p in procs:
            stop(p)
        save()
    print("MEDIANS", json.dumps({a: {w: round(statistics.median(v), 3) for w, v in ws.items()}
                                  for a, ws in results.items()}, indent=1))
    print("TIMING_JSON", outpath)

if __name__ == "__main__":
    main()
