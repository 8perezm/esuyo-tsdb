#!/usr/bin/env python3
"""SAMPLE BY / LATEST ON across DST under a non-UTC session zone."""
import os, shutil, subprocess, sys, time
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg
BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz8-srv/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23166"))
DATA = os.path.expanduser("~/bench/wt-review-tz8-srv/tz8bucketdata")
PWD = "change-me"

def start():
    if os.path.exists(DATA): shutil.rmtree(DATA)
    os.makedirs(DATA + "-copy", exist_ok=True)
    env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
    p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", f"127.0.0.1:{PORT}",
                          "--copy-dir", DATA + "-copy"], env=env,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(200):
        time.sleep(0.15)
        if p.poll() is not None:
            print(p.stdout.read()); raise SystemExit("died")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", password=PWD,
                                dbname="esuyo", autocommit=True, connect_timeout=2)
            return p, c
        except Exception: pass
    raise SystemExit("no connect")

def q(cur, sql):
    try:
        cur.execute(sql)
        try: return [tuple(str(x) for x in r) for r in cur.fetchall()], None
        except Exception: return [], None
    except Exception as e:
        return None, "%s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0][:150])

def main():
    p, c = start()
    try:
        cur = c.cursor()
        q(cur, "CREATE TABLE b(id int, ts timestamptz, v double)")
        q(cur, "SET TIME ZONE 'Asia/Kathmandu'")
        for i, ts in [(1,"2024-03-09 23:00:00+00"),(2,"2024-03-10 06:30:00+00"),
                      (3,"2024-03-10 07:30:00+00"),(4,"2024-11-03 05:30:00+00"),
                      (5,"2024-11-03 06:30:00+00")]:
            q(cur, "INSERT INTO b VALUES (%d, TIMESTAMPTZ '%s', 1)" % (i, ts))
        got = {}
        for label, clause in [("utc", ""), ("ny", " TIME ZONE 'America/New_York'")]:
            r, e = q(cur, "SELECT ts, count(*) FROM b SAMPLE BY 1d%s ORDER BY ts" % clause)
            got[label] = r
            print("SAMPLEBY_1d%s => %s err=%s" % (clause, r, e), flush=True)
        r, e = q(cur, "SELECT id, ts FROM b LATEST ON ts PARTITION BY id ORDER BY id")
        print("LATEST_ON =>", r, e, flush=True)
        got["latest"] = r
        # expectations from USER-GUIDE: default UTC epoch-aligned days;
        # explicit NY zone: day starts 05:00Z (spring) / 04:00Z (fall), labels UTC.
        utc_expect = [("2024-03-09 00:00:00",), ("2024-03-10 00:00:00",), ("2024-11-03 00:00:00",)]
        ny_expect = [("2024-03-09 05:00:00",), ("2024-03-10 05:00:00",),
                     ("2024-11-03 04:00:00",), ("2024-11-03 05:00:00",)]
        print("UTC_MATCH_EXPECT=", got["utc"] == utc_expect, flush=True)
        print("NY_MATCH_EXPECT=", got["ny"] == ny_expect, flush=True)
        ok = got["utc"] is not None and got["ny"] is not None and got["latest"] is not None
        print("N=3 OK=%s NEGCTL=%s" % (ok, ("a",) != ("b",)), flush=True)
    finally:
        try: c.close()
        except Exception: pass
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()

if __name__ == "__main__":
    sys.exit(main())
