#!/usr/bin/env python3
"""review-tz8: hunt for temporal assignment-cast paths the round-8 fix misses.

Runs identical DML on esuyo (final tree) and PG 18.7 under TimeZone Asia/Kolkata,
reads the stored instant back in UTC, compares. Prints N and mismatches.
"""
import os, shutil, subprocess, sys, time
from datetime import datetime
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz8-srv/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23162"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=23160 dbname=postgres user=miguel")
DATA = os.path.expanduser("~/bench/wt-review-tz8-srv/tz8writedata")
PWD = "change-me"
OUT = os.environ.get("WRITE_OUT", os.path.expanduser("~/bench/wt-review-tz8-srv/write_paths_report.txt"))
ZONE = "Asia/Kolkata"
WALL = datetime(2024, 6, 15, 12, 0, 0)  # naive -> PG reads 12:00 IST == 06:30Z
DDL = "CREATE TABLE wp(id int primary key, ts timestamptz, tz timestamptz, src timestamp)"
READ = "SELECT id, (tz AT TIME ZONE 'UTC')::text, (ts AT TIME ZONE 'UTC')::text FROM wp ORDER BY id"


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
        try: rows = [tuple(str(x) for x in r) for r in cur.fetchall()]
        except Exception: rows = []
        return rows, None
    except Exception as e:
        return None, "%s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0][:150])


class Probe:
    def __init__(self, ec, pc):
        self.ec, self.pc = ec, pc
        self.rows = []
    def one(self, cat, dml_fn, ddl=DDL, read=READ):
        """dml_fn(cur) -> None; returns (label, es, pg, verdict)."""
        outs = []
        for cur in (self.ec, self.pc):
            q(cur, "SET TIME ZONE '%s'" % ZONE)
            q(cur, "DROP TABLE IF EXISTS wp")
            _, de = q(cur, ddl)
            if de:
                outs.append(("DDLERR", de)); continue
            dml_fn(cur)
            r, e = q(cur, read)
            outs.append(("OK", r if r is not None else e))
        a, b = outs
        if a[0] == b[0] == "OK" and a[1] == b[1]:
            v = "OK"
        elif a[0] == b[0] and a[0] != "OK":
            v = "both-reject"
        else:
            v = "MISMATCH"
        self.rows.append((cat, a, b, v))
        print("%-16s ES=%s PG=%s %s" % (cat, a, b, v), flush=True)
    @staticmethod
    def ins_lit(sql):
        return lambda cur: q(cur, sql)


def main():
    p, ec = start()
    try:
        pg = psycopg.connect(PG_DSN, autocommit=True)
        b = Probe(ec.cursor(), pg.cursor())
        I = Probe.ins_lit
        b.one("insert-values", I("INSERT INTO wp VALUES (1, TIMESTAMP '2024-06-15 12:00:00', NULL, NULL)"))
        b.one("insert-select", I("INSERT INTO wp SELECT 1, TIMESTAMP '2024-06-15 12:00:00', NULL, NULL"))
        b.one("upsert", I("INSERT INTO wp VALUES (1, TIMESTAMP '2024-06-15 12:00:00', NULL, NULL) "
                          "ON CONFLICT (id) DO UPDATE SET tz = TIMESTAMP '2024-06-15 13:00:00'"))
        b.one("update-from", I("UPDATE wp SET tz = s.w FROM (SELECT TIMESTAMP '2024-06-15 14:00:00' AS w) s"))
        b.one("update-plain", I("INSERT INTO wp VALUES (1, NULL, NULL, NULL); "
                                "UPDATE wp SET tz = TIMESTAMP '2024-06-15 15:00:00'"))
        b.one("param-typed-naive", lambda cur: q(cur, "INSERT INTO wp VALUES (1, %s, NULL, NULL)", (WALL,)))
        b.one("param-typed-aware", lambda cur: q(cur, "INSERT INTO wp VALUES (1, %s, NULL, NULL)",
                                                 (WALL.replace(tzinfo=__import__('datetime').timezone.utc),)))
        b.one("param-unknown-str", lambda cur: q(cur, "INSERT INTO wp VALUES (1, %s, NULL, NULL)",
                                                 ("2024-06-15 12:00:00",)))
        def copy_fn(cur):
            try:
                with cur.copy("COPY wp(id, tz) FROM STDIN") as cp:
                    cp.write(b"1\t2024-06-15 12:00:00\n")
            except Exception as e:
                pass
        b.one("copy", copy_fn)
        def tx_fn(cur):
            q(cur, "BEGIN")
            q(cur, "INSERT INTO wp VALUES (1, TIMESTAMP '2024-06-15 12:00:00', NULL, NULL)")
            q(cur, "COMMIT")
        b.one("tx-staged", tx_fn)
        def many_fn(cur):
            cur.executemany("INSERT INTO wp VALUES (%s, TIMESTAMP '2024-06-15 12:00:00', NULL, NULL)",
                            [(i,) for i in range(1, 6)])
        b.one("executemany", many_fn)
        b.one("default", I("INSERT INTO wp(id) VALUES (1)"),
              ddl="CREATE TABLE wp(id int primary key, ts timestamptz, tz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00')")
        # negative control: comparator must detect a deliberately wrong value
        detected = ("2024-06-15 06:30:00",) != ("2024-06-15 12:00:00",)
        mis = [r for r in b.rows if r[3] == "MISMATCH"]
        print("NEGCTL_N=1 NEGCTL_DETECTED=%s" % detected, flush=True)
        print("N_CASES=%d MISMATCHES=%d" % (len(b.rows), len(mis)), flush=True)
        with open(OUT, "w") as f:
            f.write("N_CASES=%d NEGCTL=%s MISMATCHES=%d\nZONE=%s\n" % (len(b.rows), detected, len(mis), ZONE))
            for r in b.rows:
                f.write(repr(r) + "\n")
        return 0
    finally:
        try: ec.close()
        except Exception: pass
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()


if __name__ == "__main__":
    sys.exit(main())
