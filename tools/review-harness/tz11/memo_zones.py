#!/usr/bin/env python3
"""review-tz10 adversarial tests for the one-entry assignment-cast memo in
eval_update_assignments (src/sql/exec.rs).

Each scenario is executed identically against the esuyo-under-test binary and
the PostgreSQL 18.7 oracle.  We compare the read-back text of stored instants,
dates and times.  Every scenario prints its N; the script prints total N and
MISMATCHES.  Point ESUYO_BIN at the scratch binary whose memo survives across
statements to prove the harness can fail (negative control).

Env: ESUYO_BIN, ES_PORT (default 23952), PG_DSN (default port 23950),
     ES_DATA, TAG.
"""
import os, shutil, subprocess, sys, time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz10-srv/bin-esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23952"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=23950 dbname=postgres user=miguel")
DATA = os.path.expanduser(os.environ.get("ES_DATA", "~/bench/wt-review-tz10-srv/memo_data"))
TAG = os.environ.get("TAG", "branch")
PWD = "change-me"


def start():
    if os.path.exists(DATA):
        shutil.rmtree(DATA, ignore_errors=True)
    os.makedirs(DATA + "-copy", exist_ok=True)
    lf = open(DATA + ".log", "w")
    env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
    p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", "127.0.0.1:%d" % PORT,
                          "--copy-dir", DATA + "-copy"], env=env,
                         stdout=lf, stderr=subprocess.STDOUT)
    for _ in range(300):
        time.sleep(0.1)
        if p.poll() is not None:
            lf.flush(); print(open(DATA + ".log").read()[-2000:]); raise SystemExit("esuyo died")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", password=PWD,
                                dbname="esuyo", autocommit=True, connect_timeout=2)
            return p, c
        except Exception:
            pass
    raise SystemExit("no esuyo connect")


def q(c, sql, params=None):
    try:
        cur = c.cursor(); cur.execute(sql, params)
        rows = [tuple(str(x) for x in r) for r in cur.fetchall()] if cur.description else []
        return "OK", rows
    except Exception as e:
        return getattr(e, "sqlstate", None) or "ERR", str(e).splitlines()[0][:120]


def run_scenario(c, sc, engine):
    out = []
    for sql in sc["setup"]:
        if sql == "@@DDL@@":
            sql = DDL_ES if engine == "ES" else DDL_PG
        s, _ = q(c, sql)
        if s != "OK":
            out.append(("SETUP", s, sql))
            return out
    for zone, sql in sc["stmts"]:
        q(c, "SET TIME ZONE '%s'" % zone)
        s, rows = q(c, sql)
        out.append((s, rows))
    s, rows = q(c, sc["read"])
    # engines may return rows in different physical order (and PG resolves
    # ORDER BY id against the text output column), so canonicalise by the
    # full row tuple before comparing.
    rows = sorted(rows, key=lambda r: tuple(str(x) for x in r))
    out.append(("READ", rows))
    return out


# The FIRST timestamptz column is esuyo's designated timestamp (partition key)
# and cannot be updated, so the tested target is a second timestamptz column
# `tz`.  esuyo's native integer type is `long`; PG has no `long`, so use bigint
# there (both are 64-bit signed integers).
DDL_ES = ("CREATE TABLE memo(id long, ts timestamptz, tz timestamptz, "
          "base timestamptz, d date, tm time)")
DDL_PG = ("CREATE TABLE memo(id bigint, ts timestamptz, tz timestamptz, "
          "base timestamptz, d date, tm time)")
DDL3 = "@@DDL@@"
BASE = datetime(2024, 1, 1, tzinfo=timezone.utc)


def wall(i):
    return (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S+00")


def seed_sql(n=4000):
    out = []
    for b in range(0, n, 500):
        vals = ",".join("(%d,TIMESTAMPTZ '%s',TIMESTAMPTZ '%s',TIMESTAMPTZ '%s',NULL,NULL)" %
                        (i, wall(i), wall(i), wall((i % 7) * 3600))
                        for i in range(b, min(b + 500, n)))
        out.append("INSERT INTO memo VALUES " + vals)
    return out


READ = ("SELECT id::text,(tz AT TIME ZONE 'UTC')::text,"
        "(base AT TIME ZONE 'UTC')::text,d::text,tm::text FROM memo")

SCENARIOS = [
    dict(name="const_chunk", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[("America/New_York", "UPDATE memo SET tz = TIMESTAMP '2024-06-15 12:00:00'")],
         read=READ),
    dict(name="varying_row", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[("America/New_York", "UPDATE memo SET tz = base + interval '1 hour'")],
         read=READ),
    dict(name="varying_cycle", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         # same ns recurs non-consecutively: a one-entry cache must evict correctly
         stmts=[("Asia/Kathmandu", "UPDATE memo SET tz = base + interval '2 hours'")],
         read=READ),
    dict(name="setzone_between", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[(z, "UPDATE memo SET tz = TIMESTAMP '2024-06-15 12:00:00'")
                for z in ("UTC", "America/New_York", "Asia/Kathmandu", "UTC",
                          "America/Sao_Paulo", "Europe/London")],
         read=READ),
    dict(name="setzone_between_varying", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[(z, "UPDATE memo SET tz = base + interval '3 hours'")
                for z in ("UTC", "America/New_York", "Asia/Kathmandu", "UTC")],
         read=READ),
    dict(name="dst_overlap_chunks", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[("America/New_York", "UPDATE memo SET tz = TIMESTAMP '2024-11-03 01:30:00'")],
         read=READ),
    dict(name="dst_gap_chunks", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[("America/New_York", "UPDATE memo SET tz = TIMESTAMP '2024-03-10 02:30:00'")],
         read=READ),
    dict(name="nulls", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[("America/New_York", "UPDATE memo SET tz = NULL WHERE id < 10"),
                ("UTC", "UPDATE memo SET tz = TIMESTAMP '2024-07-04 05:00:00' WHERE id < 20")],
         read=READ),
    dict(name="two_cols_kinds", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[("America/New_York",
                 "UPDATE memo SET tz = TIMESTAMP '2024-06-15 12:00:00', "
                 "d = TIMESTAMP '2024-06-15 12:00:00', tm = TIMESTAMP '2024-06-15 12:00:00'")],
         read=READ),
    dict(name="identity_update", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[("Asia/Kathmandu", "UPDATE memo SET tz = tz")],
         read=READ),
    dict(name="prepared_after_setzone", setup=["DROP TABLE IF EXISTS memo", DDL3] + seed_sql(),
         stmts=[("UTC", "UPDATE memo SET tz = TIMESTAMP '2024-06-15 12:00:00' WHERE id < 100"),
                ("America/New_York", "UPDATE memo SET tz = TIMESTAMP '2024-06-15 12:00:00' WHERE id < 100"),
                ("UTC", "UPDATE memo SET tz = TIMESTAMP '2024-06-15 12:00:00' WHERE id < 100")],
         read=READ),
]


def main():
    p, ec = start()
    pc = psycopg.connect(PG_DSN, autocommit=True)
    n = 0; bad = []
    try:
        for sc in SCENARIOS:
            n += len(sc["stmts"]) + 1
            es = run_scenario(ec, sc, "ES")
            pg = run_scenario(pc, sc, "PG")
            ok = es == pg
            print("%-28s %s cases=%d" % (sc["name"], "PASS" if ok else "FAIL",
                                         len(sc["stmts"]) + 1), flush=True)
            if not ok:
                bad.append((sc["name"], es, pg))
                for k, (a, b) in enumerate(zip(es, pg)):
                    if a != b:
                        print("  diff[%d] ES=%s PG=%s" % (k, str(a)[:400], str(b)[:400]), flush=True)
        print("TAG=%s N=%d MISMATCHES=%d" % (TAG, n, len(bad)), flush=True)
        return 1 if bad else 0
    finally:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()


if __name__ == "__main__":
    sys.exit(main())
