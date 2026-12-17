#!/usr/bin/env python3
"""Role-enforced overhead on the BRANCH binary only (main has no roles).

Alternates a superuser/no-roles session and a non-superuser WITH TABLE
GRANTS on the same binary, 7 rounds A/B,B,A... >=5 s per measurement.
Run each invocation under ~/bench/run/quiet.
Usage: python3 timing10_role.py WORKLOAD
"""
import json, os, statistics, subprocess, sys, time
import psycopg
from timing10 import (L, RUN, BIN, PW, BOOT, NROWS, MIN_OPS, WORK,
                      conn, preload)

PORT = 22260
ROLE = "bench10"


def start():
    dd = RUN + "/ddrole"
    os.makedirs(dd, exist_ok=True)
    pwf = RUN + "/pw"
    open(pwf, "w").write(BOOT)
    log = open(RUN + "/srvrole.log", "ab")
    p = subprocess.Popen(["timeout", "900", BIN[9], "--data-dir", dd,
                          "--listen", f"127.0.0.1:{PORT}", "--auth", "scram",
                          "--user", "esuyo", "--password-file", pwf],
                         stdout=log, stderr=subprocess.STDOUT)
    for _ in range(120):
        try:
            conn(PORT).close(); return p, log
        except Exception:
            if p.poll() is not None: raise RuntimeError("server died")
            time.sleep(0.2)
    raise RuntimeError("never started")


def stop(p, log):
    p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()
    log.close()


def main():
    wl = sys.argv[1]
    out = os.path.join(RUN, "timing10_role_%s.json" % wl)
    res = {"superuser": [], "enforced": []}
    p, log = start()
    try:
        preload(PORT, True)
        for r in range(7):
            order = [("esuyo", BOOT, "superuser"), (ROLE, PW, "enforced")] if r % 2 == 0 \
                    else [(ROLE, PW, "enforced"), ("esuyo", BOOT, "superuser")]
            for user, pw, name in order:
                sc = conn(PORT, user, pw)
                sc.cursor().execute("DELETE FROM tm2"); sc.close()
                c = conn(PORT, user, pw)
                try:
                    dt, n = WORK[wl](c, 20_000_000 + r * 1_000_000)
                    res[name].append(round(dt, 3))
                    with open(out, "w") as f:
                        json.dump({"workload": wl, "seconds": res}, f, indent=1)
                    print("round%d %s %s %.3fs n=%d" % (r, name, wl, dt, n), flush=True)
                finally:
                    c.close()
    finally:
        stop(p, log)
    ms, me = statistics.median(res["superuser"]), statistics.median(res["enforced"])
    print("RESULT_ROLE %s superuser=%.3f enforced=%.3f overhead=%+.1f%%" %
          (wl, ms, me, (me / ms - 1) * 100), flush=True)

if __name__ == "__main__":
    main()
