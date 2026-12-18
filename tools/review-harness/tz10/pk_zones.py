#!/usr/bin/env python3
"""review-tz9: PRIMARY KEY on TIMESTAMPTZ — same instant written from two
different session zones must conflict (23505) like PG, incl. explicit tx and
executemany.  ES port 23712 (trust), PG port 23710 (oracle)."""
import os, sys, time, subprocess, shutil, zoneinfo
from datetime import datetime, timezone
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz9-srv/target/debug/esuyo-server"))
PG_DSN = "host=127.0.0.1 port=23710 dbname=postgres user=miguel"
PORT = int(os.environ.get("ES_PORT", "23713"))
DATA = os.path.expanduser(os.environ.get("ES_DATA", "~/bench/wt-tz10-fix-srv/tz10pkdata"))
INSTANT = datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
ZONES = ["UTC", "Asia/Kathmandu", "America/Sao_Paulo"]


def start():
    if os.path.exists(DATA): shutil.rmtree(DATA)
    os.makedirs(DATA + "-copy", exist_ok=True)
    lf = open(DATA + ".log", "w")
    env = dict(os.environ); env["ESUYO_PASSWORD"] = "change-me"
    p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", "127.0.0.1:%d" % PORT,
                          "--copy-dir", DATA + "-copy"], env=env, stdout=lf, stderr=subprocess.STDOUT)
    for _ in range(200):
        time.sleep(0.1)
        if p.poll() is not None:
            lf.flush(); print(open(DATA + ".log").read()[-1000:]); raise SystemExit("ES died")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", password="change-me",
                                dbname="esuyo", autocommit=True, connect_timeout=2); return p, c
        except Exception: pass
    lf.flush(); print(open(DATA + ".log").read()[-1000:])
    raise SystemExit("no ES connect")


def run(c, sql, params=None):
    try:
        cur = c.cursor(); cur.execute(sql, params)
        rows = [tuple(str(x) for x in r) for r in cur.fetchall()] if cur.description else []
        return "OK", rows
    except Exception as e:
        return getattr(e, "sqlstate", None) or "ERR", str(e).splitlines()[0][:80]


def main():
    p, ec = start(); n = 0; bad = []
    try:
        pc = psycopg.connect(PG_DSN, autocommit=True)
        for c in (ec, pc):
            run(c, "DROP TABLE IF EXISTS wpk")
            run(c, "CREATE TABLE wpk(tz timestamptz primary key, note text)")
        print("INSTANT=%s ZONES=%s" % (INSTANT.isoformat(), ZONES), flush=True)
        for za in ZONES:
            for zb in ZONES:
                for mode in ("plain", "tx", "execmany"):
                    n += 1
                    outs = []
                    for c in (ec, pc):
                        run(c, "DELETE FROM wpk")
                        zone_a = zoneinfo.ZoneInfo(za)
                        wa = INSTANT.astimezone(zone_a).replace(tzinfo=None)
                        zone_b = zoneinfo.ZoneInfo(zb)
                        wb = INSTANT.astimezone(zone_b).replace(tzinfo=None)
                        ca = c.cursor(); ca.execute("SET TIME ZONE '%s'" % za)
                        es, _ = run(c, "INSERT INTO wpk VALUES (%s,'a')", (wa,))
                        if mode == "tx":
                            run(c, "BEGIN")
                        if mode == "execmany":
                            try:
                                cur = c.cursor(); cur.execute("SET TIME ZONE '%s'" % zb)
                                cur.executemany("INSERT INTO wpk VALUES (%s,%s)",
                                                [(wb, "b"), (wb, "c")])
                                es2 = "OK"
                            except Exception as e:
                                es2 = getattr(e, "sqlstate", None) or "ERR"
                        else:
                            cb = c.cursor(); cb.execute("SET TIME ZONE '%s'" % zb)
                            es2, _ = run(c, "INSERT INTO wpk VALUES (%s,'b')", (wb,))
                        if mode == "tx":
                            run(c, "ROLLBACK")
                        cnt, rows = run(c, "SELECT COUNT(*)::text FROM wpk")
                        outs.append((es, es2, cnt, rows))
                    if outs[0] != outs[1]:
                        bad.append((za, zb, mode, outs[0], outs[1]))
                        print("MISMATCH %s->%s %s ES=%s PG=%s" % (za, zb, mode, outs[0], outs[1]), flush=True)
                    elif za == zb or mode == "plain":
                        print("OK %s->%s %s %s" % (za, zb, mode, outs[0]), flush=True)
        print("N=%d MISMATCHES=%d" % (n, len(bad)), flush=True)
        return 1 if bad else 0
    finally:
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()


if __name__ == "__main__": sys.exit(main())
