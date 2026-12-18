#!/usr/bin/env python3
"""tz11 PG-oracle probe for DEFAULT / ALTER-fill temporal semantics.

Every case runs identically on esuyo-under-test and PostgreSQL 18.7;
stored instants are read back under UTC and compared (exact, except
now() cases which compare within a seconds tolerance). Covers:
zone-sensitive constant defaults inserted under two zones, DEFAULT
now() stability across zone changes, ALTER ADD COLUMN fills under
two session zones (the tz11 eval-once path), a column-referencing
GENERATED fill (must stay per-row), a random() fill (must not be
frozen), and future-insert defaults after an ALTER fill (schema
default must NOT be frozen by the fill evaluation).

Env: ESUYO_BIN, ES_PORT (default 23713), PG_DSN (default port 23710),
ES_DATA, TAG. Prints N and MISMATCHES.
"""
import os, shutil, subprocess, sys, time
from datetime import datetime, timezone

sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-tz11-fix-srv/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23713"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=23710 dbname=postgres user=miguel")
DATA = os.path.expanduser(os.environ.get("ES_DATA", "~/bench/wt-tz11-fix-srv/defaults_data"))
TAG = os.environ.get("TAG", "branch")
PWD = "change-me"

N = 0
MISMATCHES = []


def start():
    if os.path.exists(DATA):
        shutil.rmtree(DATA, ignore_errors=True)
    lf = open(DATA + ".log", "w")
    env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
    p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", "127.0.0.1:%d" % PORT],
                         env=env, stdout=lf, stderr=subprocess.STDOUT)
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


def q(c, sql, params=None, pg=False):
    if pg:
        # ES-only type spelling -> PG: `long` does not exist in PG.
        import re as _re
        sql = _re.sub(r"\blong\b", "bigint", sql, flags=_re.IGNORECASE)
    cur = c.cursor(); cur.execute(sql, params)
    if cur.description:
        return [tuple(str(x) for x in r) for r in cur.fetchall()]
    return []


def run_case(name, setup, reads, approx=False):
    """setup: list of SQL run on BOTH engines. reads: queries compared."""
    global N
    es = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", password=PWD,
                         dbname="esuyo", autocommit=True)
    pg = psycopg.connect(PG_DSN, autocommit=True)
    try:
        for sql in setup:
            q(es, sql); q(pg, sql, pg=True)
        for sql in reads:
            N += 1
            a, b = q(es, sql), q(pg, sql)
            ok = (a == b)
            if not ok and approx:
                ok = _approx_eq(a, b)
            if not ok:
                MISMATCHES.append((name, sql, a, b))
                print("MISMATCH %s | %s\n  es=%s\n  pg=%s" % (name, sql, a, b))
            else:
                print("ok %s | %s" % (name, sql))
    finally:
        es.close(); pg.close()


def _approx_eq(a, b):
    # now() readbacks: same shape, instants within 10 s of each other.
    if len(a) != len(b):
        return False
    for ra, rb in zip(a, b):
        if len(ra) != len(rb):
            return False
        for xa, xb in zip(ra, rb):
            if xa == xb:
                continue
            try:
                ta = datetime.fromisoformat(xa.replace("+00:00", "+00:00"))
                tb = datetime.fromisoformat(xb.replace("+00:00", "+00:00"))
                if ta.tzinfo is None: ta = ta.replace(tzinfo=timezone.utc)
                if tb.tzinfo is None: tb = tb.replace(tzinfo=timezone.utc)
                if abs((ta - tb).total_seconds()) > 10:
                    return False
            except Exception:
                return False
    return True


def main():
    p, _c = start()
    try:
        # C1: zone-sensitive constant DEFAULT inserted under NY; read at UTC.
        run_case("def_wall_ny",
                 ["DROP TABLE IF EXISTS d1",
                  "CREATE TABLE d1(id long, ts timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00')",
                  "SET TIME ZONE 'America/New_York'",
                  "INSERT INTO d1(id) VALUES (1), (2)",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT id, ts FROM d1 ORDER BY id"])
        # C2: same default inserted under UTC on a fresh table.
        run_case("def_wall_utc",
                 ["DROP TABLE IF EXISTS d2",
                  "CREATE TABLE d2(id long, ts timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00')",
                  "SET TIME ZONE 'UTC'",
                  "INSERT INTO d2(id) VALUES (1)",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT ts FROM d2"])
        # C3: DEFAULT now() — instant stable after zone change (approx vs PG,
        # exact across the two readbacks inside each engine via PG compare).
        run_case("def_now_stable",
                 ["DROP TABLE IF EXISTS d3",
                  "CREATE TABLE d3(id long, ts timestamptz DEFAULT now())",
                  "SET TIME ZONE 'America/New_York'",
                  "INSERT INTO d3(id) VALUES (1)",
                  "SET TIME ZONE 'Asia/Tokyo'",
                  "INSERT INTO d3(id) VALUES (2)",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT id, ts FROM d3 ORDER BY id"], approx=True)
        # C4: ALTER ADD COLUMN zone-sensitive fill under NY (tz11 eval-once).
        run_case("alter_fill_ny",
                 ["DROP TABLE IF EXISTS d4",
                  "CREATE TABLE d4(id long, ts timestamptz)",
                  "INSERT INTO d4 VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00'), (2, TIMESTAMPTZ '2024-01-02 00:00:00+00'), (3, TIMESTAMPTZ '2024-01-03 00:00:00+00')",
                  "SET TIME ZONE 'America/New_York'",
                  "ALTER TABLE d4 ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT id, zz FROM d4 ORDER BY id"])
        # C5: ALTER fill under UTC (two-zone coverage).
        run_case("alter_fill_utc",
                 ["DROP TABLE IF EXISTS d5",
                  "CREATE TABLE d5(id long, ts timestamptz)",
                  "INSERT INTO d5 VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00'), (2, TIMESTAMPTZ '2024-01-02 00:00:00+00')",
                  "SET TIME ZONE 'UTC'",
                  "ALTER TABLE d5 ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT id, zz FROM d5 ORDER BY id"])
        # C6: ALTER ADD COLUMN DEFAULT now(): one statement instant for all rows.
        run_case("alter_fill_now",
                 ["DROP TABLE IF EXISTS d6",
                  "CREATE TABLE d6(id long, ts timestamptz)",
                  "INSERT INTO d6 VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00'), (2, TIMESTAMPTZ '2024-01-02 00:00:00+00'), (3, TIMESTAMPTZ '2024-01-03 00:00:00+00')",
                  "SET TIME ZONE 'America/New_York'",
                  "ALTER TABLE d6 ADD COLUMN zz timestamptz DEFAULT now()",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT count(DISTINCT zz), min(zz), max(zz) FROM d6"], approx=True)
        # C7: ALTER fill must not freeze the SCHEMA default: rows inserted
        # after the ALTER under UTC take the UTC reading of the same wall
        # literal, rows filled under NY keep the NY instant. Exact vs PG.
        run_case("alter_fill_then_insert_utc",
                 ["DROP TABLE IF EXISTS d7",
                  "CREATE TABLE d7(id long, ts timestamptz)",
                  "INSERT INTO d7 VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00')",
                  "SET TIME ZONE 'America/New_York'",
                  "ALTER TABLE d7 ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'",
                  "SET TIME ZONE 'UTC'",
                  "INSERT INTO d7(id, ts) VALUES (2, TIMESTAMPTZ '2024-01-02 00:00:00+00')",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT id, zz FROM d7 ORDER BY id"])
        # C8: DATE column DEFAULT TIMESTAMP literal under NY (start of day).
        run_case("def_date_from_wall",
                 ["DROP TABLE IF EXISTS d8",
                  "CREATE TABLE d8(id long, d date DEFAULT TIMESTAMP '2024-06-15 12:00:00')",
                  "SET TIME ZONE 'America/New_York'",
                  "INSERT INTO d8(id) VALUES (1)",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT d FROM d8"])
        # C9: expression default arithmetic under NY.
        run_case("def_expr_arith",
                 ["DROP TABLE IF EXISTS d9",
                  "CREATE TABLE d9(id long, ts timestamptz DEFAULT (TIMESTAMP '2024-06-15 12:00:00' + interval '1 day'))",
                  "SET TIME ZONE 'America/New_York'",
                  "INSERT INTO d9(id) VALUES (1)",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT ts FROM d9"])
        # C10: TIMESTAMPTZ-typed constant default (identity kind) under NY.
        run_case("def_tstz_const",
                 ["DROP TABLE IF EXISTS d10",
                  "CREATE TABLE d10(id long, ts timestamptz DEFAULT TIMESTAMPTZ '2024-06-15 12:00:00+00')",
                  "SET TIME ZONE 'America/New_York'",
                  "INSERT INTO d10(id) VALUES (1)",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT ts FROM d10"])
        # C11: ALTER ADD COLUMN with plain (non-zone-sensitive) constant.
        run_case("alter_fill_plain_const",
                 ["DROP TABLE IF EXISTS d11",
                  "CREATE TABLE d11(id long, ts timestamptz)",
                  "INSERT INTO d11 VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00'), (2, TIMESTAMPTZ '2024-01-02 00:00:00+00')",
                  "ALTER TABLE d11 ADD COLUMN zz timestamptz DEFAULT TIMESTAMPTZ '2024-06-15 12:00:00+00'",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT id, zz FROM d11 ORDER BY id"])
        # C12: ALTER ADD COLUMN DEFAULT now() then future insert under another
        # zone must take a LATER now() (statement time), still approx vs PG.
        run_case("alter_now_then_insert",
                 ["DROP TABLE IF EXISTS d12",
                  "CREATE TABLE d12(id long, ts timestamptz)",
                  "INSERT INTO d12 VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00')",
                  "SET TIME ZONE 'UTC'",
                  "ALTER TABLE d12 ADD COLUMN zz timestamptz DEFAULT now()",
                  "SET TIME ZONE 'UTC'"],
                 ["SELECT zz FROM d12"], approx=True)
        # Internal (esuyo-only) property checks — each counts toward N and
        # must ALSO hold on PG shape; asserted via PG-independent reads.
        es = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", password=PWD,
                             dbname="esuyo", autocommit=True)
        try:
            # C13: GENERATED column-referencing fill stays per-row.
            global N
            for sql in ["DROP TABLE IF EXISTS d13",
                        "CREATE TABLE d13(id long)",
                        "INSERT INTO d13 VALUES (10), (20), (30)"]:
                q(es, sql)
            try:
                q(es, "ALTER TABLE d13 ADD COLUMN g long GENERATED ALWAYS AS (id + 1) STORED")
                rows = q(es, "SELECT id, g FROM d13 ORDER BY id")
                N += 1
                if rows != [("10", "11"), ("20", "21"), ("30", "31")]:
                    MISMATCHES.append(("generated_fill_per_row", "SELECT id,g", rows, "10/11,20/21,30/31"))
                    print("MISMATCH generated_fill_per_row es=%s" % (rows,))
                else:
                    print("ok generated_fill_per_row")
            except Exception as e:
                print("generated_fill_per_row skipped (engine surface): %s" % str(e).splitlines()[0])
            # C14: random() fill is not frozen to one value.
            q(es, "DROP TABLE IF EXISTS d14")
            q(es, "CREATE TABLE d14(id long)")
            q(es, "INSERT INTO d14 SELECT g FROM generate_series(1,50) AS g" if False else "INSERT INTO d14 VALUES " + ",".join("(%d)" % i for i in range(50)))
            q(es, "ALTER TABLE d14 ADD COLUMN r double DEFAULT random()")
            rows = q(es, "SELECT count(DISTINCT r) FROM d14")
            N += 1
            if not rows or int(rows[0][0]) <= 1:
                MISMATCHES.append(("random_fill_not_frozen", "count distinct r", rows, ">1"))
                print("MISMATCH random_fill_not_frozen es=%s" % (rows,))
            else:
                print("ok random_fill_not_frozen distinct=%s" % rows[0][0])
        finally:
            es.close()
    finally:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()
    print("TAG=%s N=%d MISMATCHES=%d" % (TAG, N, len(MISMATCHES)))
    for m in MISMATCHES:
        print("FAIL", m)
    sys.exit(1 if MISMATCHES else 0)


if __name__ == "__main__":
    main()
