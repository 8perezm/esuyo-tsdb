#!/usr/bin/env python3
"""Diagnose the multi-row INSERT slowdown without editing product source.
A: 1000-value INSERT ... VALUES (walks 2000 AST expressions per statement).
B: INSERT ... SELECT from a 1000-row source table (few AST expressions).
If A regresses on the branch but B does not, the cost is the extra
per-expression AST walk (tainted_cte_names -> walk_query_read) added
to rewrite_statement, not privilege checks / locks / row materialisation.
"""
import json, os, statistics, subprocess, sys, time
import psycopg

L = os.path.expanduser("~/bench/wt-review-roles9-lap")
RUN = "/dev/shm/roles9-bisect"
PORTS = {9: 22143, "m": 22144}
BIN = {9: L + "/bin-roles9/esuyo-server", "m": L + "/bin-main9/esuyo-server"}
BOOT = "bootpw"
ROUNDS = 3
BATCH = 300   # statements per measurement (~3-6 s)


def conn(port):
    return psycopg.connect(host="127.0.0.1", port=port, user="esuyo", password=BOOT,
                           dbname="esuyo", autocommit=True, connect_timeout=10)


def start(kind):
    dd = RUN + "/dd" + str(kind)
    os.makedirs(dd, exist_ok=True)
    pwf = RUN + "/pw"; open(pwf, "w").write(BOOT)
    log = open(RUN + "/s%s.log" % kind, "ab")
    p = subprocess.Popen(["timeout", "600", BIN[kind], "--data-dir", dd,
                          "--listen", "127.0.0.1:%d" % PORTS[kind], "--auth", "scram",
                          "--user", "esuyo", "--password-file", pwf],
                         stdout=log, stderr=subprocess.STDOUT)
    end = time.time() + 40
    while time.time() < end:
        try:
            conn(PORTS[kind]).close(); return p, log
        except Exception:
            if p.poll() is not None: raise RuntimeError("server died")
            time.sleep(0.2)
    raise RuntimeError("no start")


def prep(port):
    c = conn(port)
    for st in ("DROP TABLE IF EXISTS dst CASCADE", "DROP TABLE IF EXISTS src CASCADE",
               "CREATE TABLE dst (a LONG, b TEXT)", "CREATE TABLE src (a LONG, b TEXT)"):
        c.execute(st)
    with c.cursor().copy("COPY src FROM STDIN") as cp:
        for i in range(1000): cp.write_row((i, "x"))
    c.close()


def work_values(c):
    t0 = time.time()
    for b in range(BATCH):
        v = ",".join("(%d,'x')" % (b * 1000 + j) for j in range(1000))
        c.execute("INSERT INTO dst VALUES " + v)
    return time.time() - t0


def work_select(c):
    t0 = time.time()
    for b in range(BATCH):
        c.execute("INSERT INTO dst SELECT a + %d, b FROM src" % (b * 1000))
    return time.time() - t0


def main():
    os.makedirs(RUN, exist_ok=True)
    procs = []
    try:
        for k in (9, "m"):
            p, l = start(k); procs.append((p, l))
            prep(PORTS[k])
        res = {("A", 9): [], ("A", "m"): [], ("B", 9): [], ("B", "m"): []}
        for rnd in range(ROUNDS):
            order = [9, "m"] if rnd % 2 == 0 else ["m", 9]
            for k in order:
                port = PORTS[k]; c = conn(port)
                c.execute("DELETE FROM dst")
                dt = work_values(c); res[("A", k)].append(round(dt, 3))
                c.execute("DELETE FROM dst")
                dt = work_select(c); res[("B", k)].append(round(dt, 3))
                c.close()
                print("round%d kind=%s values=%.3f select=%.3f" %
                      (rnd, k, res[("A", k)][-1], res[("B", k)][-1]), flush=True)
        ma = {k: statistics.median(v) for k, v in res.items()}
        print("MEDIANS", json.dumps({str(k): round(v, 3) for k, v in ma.items()}), flush=True)
        print("A_delta=%+.1f%% B_delta=%+.1f%%" %
              ((ma[("A", 9)] / ma[("A", "m")] - 1) * 100,
               (ma[("B", 9)] / ma[("B", "m")] - 1) * 100), flush=True)
        json.dump({str(k): v for k, v in res.items()}, open(RUN + "/bisect9.json", "w"), indent=1)
    finally:
        for p, l in procs:
            p.terminate()
            try: p.wait(timeout=10)
            except Exception: p.kill()
            l.close()


if __name__ == "__main__":
    main()
