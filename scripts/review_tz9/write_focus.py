#!/usr/bin/env python3
"""Focused verification of assignment-cast gaps found by write_paths.py."""
import os, shutil, subprocess, sys, time
from datetime import datetime, timezone
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz8-srv/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23163"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=23160 dbname=postgres user=miguel")
DATA = os.path.expanduser("~/bench/wt-review-tz8-srv/tz8focusdata")
PWD = "change-me"
ZONE = "Asia/Kolkata"
WALL = datetime(2024, 6, 15, 12, 0, 0)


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
            print(p.stdout.read()); raise SystemExit("esuyo died")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", password=PWD,
                                dbname="esuyo", autocommit=True, connect_timeout=2)
            return p, c
        except Exception:
            continue
    raise SystemExit("no connect")


def q(cur, sql, params=None):
    try:
        cur.execute(sql, params)
        try: return [tuple(str(x) for x in r) for r in cur.fetchall()], None
        except Exception: return [], None
    except Exception as e:
        return None, "%s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0][:140])


def setup(cur):
    q(cur, "DROP TABLE IF EXISTS wf")
    q(cur, "CREATE TABLE wf(id int primary key, tz timestamptz)")
    q(cur, "SET TIME ZONE '%s'" % ZONE)


def main():
    p, es = start()
    try:
        pg = psycopg.connect(PG_DSN, autocommit=True)
        DDL = "CREATE TABLE wf(id int primary key, tz timestamptz)"
        cases = []
        for name, fn in [
            ("A bound-naive-param", lambda c: q(c, "INSERT INTO wf VALUES (1, %s)", (WALL,))),
            ("B bound-str-param", lambda c: q(c, "INSERT INTO wf VALUES (1, %s)", ("2024-06-15 12:00:00",))),
            ("C bound-aware-UTC", lambda c: q(c, "INSERT INTO wf VALUES (1, %s)", (WALL.replace(tzinfo=timezone.utc),))),
            ("D literal-literal", lambda c: q(c, "INSERT INTO wf VALUES (1, TIMESTAMP '2024-06-15 12:00:00')")),
            ("E update-literal", lambda c: (q(c, "INSERT INTO wf VALUES (1, NULL)"), q(c, "UPDATE wf SET tz = TIMESTAMP '2024-06-15 12:00:00'"))[-1]),
            ("F executemany-literal", lambda c: (c.executemany("INSERT INTO wf VALUES (%s, TIMESTAMP '2024-06-15 12:00:00')", [(i,) for i in range(1, 4)]), (None, None))[1]),
            ("G executemany-param", lambda c: (c.executemany("INSERT INTO wf VALUES (%s, %s)", [(i, WALL) for i in range(1, 4)]), (None, None))[1]),
            ("H copy-text", lambda c: (lambda: None)()),
        ]:
            got = []
            for cur, tag in ((es.cursor(), "ES"), (pg.cursor(), "PG")):
                q(cur, "DROP TABLE IF EXISTS wf"); q(cur, DDL); q(cur, "SET TIME ZONE '%s'" % ZONE)
                if name == "H copy-text":
                    try:
                        with cur.copy("COPY wf(id, tz) FROM STDIN") as cp:
                            cp.write(b"1\t2024-06-15 12:00:00\n")
                    except Exception as e:
                        got.append((tag, "COPYERR " + str(e)[:100])); continue
                else:
                    r, e = fn(cur)
                    if e: got.append((tag, "DMLERR " + str(e))); continue
                r, e = q(cur, "SELECT id, tz::text, extract(epoch FROM tz)::text FROM wf ORDER BY id")
                got.append((tag, (r, e)))
            esv, pgv = got[0][1], got[1][1]
            v = "OK" if esv == pgv else "MISMATCH"
            print("%-22s ES=%s PG=%s %s" % (name, esv, pgv, v), flush=True)
            cases.append((name, esv, pgv, v))
        mis = [c for c in cases if c[3] == "MISMATCH"]
        print("N=%d MISMATCHES=%d" % (len(cases), len(mis)), flush=True)
        with open(os.path.expanduser("~/bench/wt-review-tz8-srv/write_focus_report.txt"), "w") as f:
            f.write("N=%d MISMATCHES=%d ZONE=%s\n" % (len(cases), len(mis), ZONE))
            for c in cases: f.write(repr(c) + "\n")
        return 0
    finally:
        try: es.close()
        except Exception: pass
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()


if __name__ == "__main__":
    sys.exit(main())
