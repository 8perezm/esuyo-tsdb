#!/usr/bin/env python3
"""Minimal, self-contained repros for the materialized-view review findings."""
import sys, os, time, re
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def section(name):
    print("\n=== " + name + " ===", flush=True)

def mk(name):
    s = Server(name); c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    return s, c

def main():
    section("1. GROUP BY key order breaks incremental refresh")
    s, c = mk("r_grp")
    try:
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5),('2026-12-11 10:45:00','BBB',7)")
        Q = "SELECT sym, date_trunc('hour', ts) AS b, SUM(qty) AS s FROM t GROUP BY sym, date_trunc('hour', ts)"
        q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:20:00','AAA',11)")
        print("refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
        live = rows_sorted(c, Q); mv = rows_sorted(c, "SELECT * FROM mv")
        print("MATCH" if live==mv else "DIVERGED", "live:", live, "mv:", mv, flush=True)
    finally: s.stop()

    section("2. matview-over-matview incremental stale")
    s, c = mk("r_mom")
    try:
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        q(c, "CREATE MATERIALIZED VIEW m1 AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        q(c, "CREATE MATERIALIZED VIEW m2 AS SELECT date_trunc('day', ts) AS d, SUM(s) AS tot, COUNT(*) AS n FROM m1 GROUP BY date_trunc('day', ts)")
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:45:00','BBB',13)")
        print("refresh m1:", try_sql(c, "REFRESH MATERIALIZED VIEW m1")[0], flush=True)
        print("refresh m2:", try_sql(c, "REFRESH MATERIALIZED VIEW m2")[0], flush=True)
        live = rows_sorted(c, "SELECT date_trunc('day', ts) AS d, SUM(s) AS tot, COUNT(*) AS n FROM m1 GROUP BY date_trunc('day', ts)")
        mv = rows_sorted(c, "SELECT * FROM m2")
        print("MATCH" if live==mv else "DIVERGED", "live:", live, "mv:", mv, flush=True)
    finally: s.stop()

    section("3. DATE/TIME/TIMESTAMPTZ column types lost")
    s, c = mk("r_types")
    try:
        q(c, "DROP TABLE t")
        q(c, "CREATE TABLE t (ts TIMESTAMPTZ, d DATE, tm TIME, tsn TIMESTAMP, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-03-08 06:30:00+00','2026-03-08','10:20:30','2026-03-08 06:30:00',5)")
        q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, d, tm, tsn, qty FROM t")
        print("mv desc:", [(d.name, d.type_code) for d in c.execute("SELECT * FROM mv").description], flush=True)
        print("mv row:", q(c, "SELECT * FROM mv"), flush=True)
        print("types:", q(c, "SELECT column_name, data_type FROM information_schema.columns WHERE table_name='mv' ORDER BY ordinal_position"), flush=True)
    finally: s.stop()

    section("4. TIMESTAMPTZ date_trunc under non-UTC session zone")
    s, c = mk("r_tz")
    try:
        q(c, "DROP TABLE t")
        q(c, "CREATE TABLE t (ts TIMESTAMPTZ, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-03-08 06:30:00+00','AAA',5),('2026-03-08 07:30:00+00','AAA',7)")
        Q = "SELECT date_trunc('hour', ts) AS b, SUM(qty) AS s FROM t GROUP BY date_trunc('hour', ts)"
        q(c, "SET TIME ZONE 'Asia/Kolkata'")
        q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        q(c, "INSERT INTO t VALUES ('2026-03-08 06:45:00+00','BBB',11)")
        print("refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv")[0], flush=True)
        live = rows_sorted(c, Q); mv = rows_sorted(c, "SELECT * FROM mv")
        print("MATCH" if live==mv else "DIVERGED", "live:", live, "mv:", mv, flush=True)
    finally: s.stop()

    section("5. quoted mixed-case matview names: REFRESH/DROP fail")
    s, c = mk("r_quote")
    try:
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f'CREATE MATERIALIZED VIEW "MyMV" AS {Q}')
        print("select exact:", try_sql(c, 'SELECT COUNT(*) FROM "MyMV"'), flush=True)
        print("select lowercase:", try_sql(c, 'SELECT COUNT(*) FROM mymv'), flush=True)
        print("refresh exact:", try_sql(c, 'REFRESH MATERIALIZED VIEW "MyMV"'), flush=True)
        print("drop exact:", try_sql(c, 'DROP MATERIALIZED VIEW "MyMV"'), flush=True)
        print("pg_matviews:", try_sql(c, "SELECT matviewname FROM pg_matviews"), flush=True)
        print("pg_class:", try_sql(c, "SELECT relname FROM pg_class WHERE relname='MyMV'"), flush=True)
    finally: s.stop()

    section("6. DROP dependency / CASCADE")
    s, c = mk("r_dep")
    try:
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW parent AS {Q}")
        q(c, f"CREATE MATERIALIZED VIEW child AS SELECT SUM(s) AS tot FROM parent")
        print("drop parent:", try_sql(c, "DROP MATERIALIZED VIEW parent"), flush=True)
        print("child exists:", try_sql(c, "SELECT COUNT(*) FROM child"), flush=True)
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:45:00','BBB',7)")
        print("refresh child:", try_sql(c, "REFRESH MATERIALIZED VIEW child"), flush=True)
        print("child rows:", try_sql(c, "SELECT * FROM child"), flush=True)
        print("drop parent cascade:", try_sql(c, "DROP MATERIALIZED VIEW parent CASCADE"), flush=True)
        print("child after cascade:", try_sql(c, "SELECT COUNT(*) FROM child"), flush=True)
        print("pg_depend count:", try_sql(c, "SELECT COUNT(*) FROM pg_depend"), flush=True)
    finally: s.stop()

    section("7. source RENAME collides with same-named column")
    s, c = mk("r_rename")
    try:
        q(c, "DROP TABLE t")
        q(c, "CREATE TABLE tt (tt TIMESTAMP, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO tt VALUES ('2026-12-11 10:15:00','AAA',5)")
        q(c, "CREATE MATERIALIZED VIEW mvt AS SELECT tt, sym, SUM(qty) FROM tt SAMPLE BY 1h")
        print("rename:", try_sql(c, "ALTER TABLE tt RENAME TO tt2"), flush=True)
        q(c, "INSERT INTO tt2 VALUES ('2026-12-11 10:20:00','AAA',9)")
        print("refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mvt"), flush=True)
        print("live:", rows_sorted(c, "SELECT tt, sym, SUM(qty) FROM tt2 SAMPLE BY 1h"), flush=True)
        print("mvt:", rows_sorted(c, "SELECT * FROM mvt"), flush=True)
    finally: s.stop()

    section("8. unpopulated view read error message doubled")
    s, c = mk("r_nopop")
    try:
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW mv AS {Q} WITH NO DATA")
        print("read:", try_sql(c, "SELECT * FROM mv"), flush=True)
    finally: s.stop()

    section("9. REFRESH/CREATE inside transaction not refused, ROLLBACK ineffective")
    s, c = mk("r_tx")
    try:
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        import psycopg
        c2 = psycopg.connect(s.dsn(), autocommit=False)
        cur = c2.cursor(); cur.execute("BEGIN")
        cur.execute("INSERT INTO t VALUES ('2026-12-11 10:45:00','AAA',9)")
        cur.execute("REFRESH MATERIALIZED VIEW mv")
        c2.rollback(); c2.close()
        print("mv rows after tx rollback (insert was also rolled back):", rows_sorted(c, "SELECT * FROM mv"), flush=True)
        c3 = psycopg.connect(s.dsn(), autocommit=False)
        cur = c3.cursor(); cur.execute("BEGIN")
        cur.execute("CREATE MATERIALIZED VIEW txmv AS " + Q)
        c3.rollback(); c3.close()
        print("txmv after rollback:", try_sql(c, "SELECT * FROM txmv"), flush=True)
    finally: s.stop()

    section("10. adult staging leftovers after crash")
    import subprocess, threading, random, shutil
    srv = None
    try:
        srv = Server("r_crash")
        c = srv.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        data = "".join(f"2026-12-11 10:00:{i%60:02d}\tS{i%5}\t{i}.0\t1\n" for i in range(8000))
        with c.cursor() as cur:
            with cur.copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp: cp.write(data)
        th = threading.Thread(target=lambda: try_sql(srv.conn(), "CREATE MATERIALIZED VIEW mvc AS SELECT ts, sym, px, qty FROM t"))
        th.start(); time.sleep(0.01); srv.kill9(); th.join(timeout=5)
        c = srv.restart()
        left = [str(p.relative_to(srv.dir)) for p in srv.dir.rglob("*__mvstage*")]
        log = srv.log.read_text(errors="replace")
        print("staging entries left:", left[:10], "total:", len(left), "orphan warnings:", log.count("orphaned materialized-view staging"), flush=True)
    finally:
        if srv: srv.stop()

if __name__ == "__main__":
    main()
