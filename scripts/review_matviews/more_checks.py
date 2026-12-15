#!/usr/bin/env python3
import sys, os, time, pathlib
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def run(c, sql):
    ok, r = try_sql(c, sql)
    print(("OK " if ok else "ERR "), sql[:100], "=>", (r if not ok else (r if r is not None else "")), flush=True)
    return ok, r

def main():
    s = Server("more")
    try:
        c = s.conn()
        run(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        run(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty), COUNT(*) FROM t SAMPLE BY 1h"
        # 1. source rename where column has same name as table
        run(c, "CREATE TABLE tt (tt TIMESTAMP, sym SYMBOL, qty LONG)")
        run(c, "INSERT INTO tt VALUES ('2026-12-11 10:15:00','AAA',5)")
        run(c, "CREATE MATERIALIZED VIEW mvt AS SELECT tt, sym, SUM(qty) FROM tt SAMPLE BY 1h")
        run(c, "SELECT * FROM mvt ORDER BY 1,2")
        run(c, "ALTER TABLE tt RENAME TO tt2")
        run(c, "INSERT INTO tt2 VALUES ('2026-12-11 10:20:00','AAA',9)")
        run(c, "REFRESH MATERIALIZED VIEW mvt")
        if run(c, "SELECT * FROM mvt ORDER BY 1,2")[0]:
            print("live:", rows_sorted(c, "SELECT tt, sym, SUM(qty) FROM tt2 SAMPLE BY 1h"), flush=True)

        # normal source rename
        run(c, "CREATE MATERIALIZED VIEW mv AS "+Q)
        run(c, "ALTER TABLE t RENAME TO t2")
        run(c, "INSERT INTO t2 VALUES ('2026-12-11 10:45:00','BBB',7)")
        run(c, "REFRESH MATERIALIZED VIEW mv")
        run(c, "SELECT * FROM mv ORDER BY 1,2")

        # 2. drop/recreate source under same name
        run(c, "DROP TABLE t2 CASCADE")
        run(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        run(c, "INSERT INTO t VALUES ('2026-12-11 11:15:00','CCC',11)")
        # mv was cascaded? then skip if gone
        run(c, "CREATE MATERIALIZED VIEW mv AS "+Q)
        run(c, "INSERT INTO t VALUES ('2026-12-11 11:45:00','DDD',13)")
        run(c, "REFRESH MATERIALIZED VIEW mv")
        run(c, "SELECT * FROM mv ORDER BY 1,2")
        run(c, "DROP TABLE t")
        run(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        run(c, "INSERT INTO t VALUES ('2026-12-11 12:00:00','EEE',17)")
        run(c, "REFRESH MATERIALIZED VIEW mv")
        print("MV after drop/recreate t:", rows_sorted(c, "SELECT * FROM mv"), flush=True)
        print("live after drop/recreate t:", rows_sorted(c, Q), flush=True)

        # 3. ALTER source drop/add column invalid then recover
        run(c, "CREATE MATERIALIZED VIEW mvq AS SELECT ts, SUM(qty) FROM t SAMPLE BY 1h")
        run(c, "ALTER TABLE t DROP COLUMN qty")
        ok, r = try_sql(c, "REFRESH MATERIALIZED VIEW mvq"); print("refresh broken definition =>", ok, r, flush=True)
        print("reads keep old:", rows_sorted(c, "SELECT * FROM mvq"), flush=True)
        run(c, "ALTER TABLE t ADD COLUMN qty LONG")
        run(c, "INSERT INTO t VALUES ('2026-12-11 12:10:00','ZZZ',21)")
        ok, r = try_sql(c, "REFRESH MATERIALIZED VIEW mvq"); print("refresh after fix =>", ok, r, flush=True)
        print("mvq after fix:", rows_sorted(c, "SELECT * FROM mvq"), flush=True)

        # 4. ALTER on matview itself
        run(c, "ALTER MATERIALIZED VIEW mv RENAME TO mvren")
        run(c, "ALTER TABLE mvren ADD COLUMN zz LONG")
        run(c, "ALTER MATERIALIZED VIEW mvren RENAME TO mv")
        run(c, "ALTER MATERIALIZED VIEW mv SET SCHEMA public")

        # 5. refresh inside explicit transaction (rollback visible?)
        run(c, "DROP MATERIALIZED VIEW IF EXISTS mvt")
        run(c, "CREATE MATERIALIZED VIEW mvt AS "+Q)
        print("mvt before:", rows_sorted(c, "SELECT * FROM mvt"), flush=True)
        run(c, "INSERT INTO t VALUES ('2026-12-11 13:15:00','TXN',99)")
        c2 = s.conn(autocommit=False)
        try:
            cur = c2.cursor(); cur.execute("BEGIN"); cur.execute("REFRESH MATERIALIZED VIEW mvt")
            print("refresh inside tx executed", flush=True)
            cur.execute("ROLLBACK")
            print("rolled back", flush=True)
        except Exception as e:
            print("tx refresh error:", getattr(e,'sqlstate',None), e, flush=True)
            try: c2.rollback()
            except Exception: pass
        finally:
            c2.close()
        print("mvt after tx rollback:", rows_sorted(c, "SELECT * FROM mvt"), flush=True)
        print("live:", rows_sorted(c, Q), flush=True)
        # also CREATE inside tx rollback
        try:
            c3 = s.conn(autocommit=False)
            cur = c3.cursor(); cur.execute("BEGIN")
            cur.execute("CREATE MATERIALIZED VIEW txmv AS "+Q)
            c3.rollback(); c3.close()
        except Exception as e:
            print("tx create error:", getattr(e,'sqlstate',None), e, flush=True)
        ok, r = try_sql(c, "SELECT * FROM txmv")
        print("txmv after rollback select:", ok, r if ok else r, flush=True)

        # 6. AUTO_REFRESH failing view hot loop
        s2 = Server("auto")
        try:
            c = s2.conn()
            run(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
            run(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
            run(c, "CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS "+Q)
            run(c, "ALTER TABLE t DROP COLUMN qty")  # defining query now invalid
            time.sleep(1.3)
            t0 = time.time(); errs = 0
            for i in range(50):
                ok, r = try_sql(c, "SELECT 1")
                if not ok: errs += 1
            dt = time.time() - t0
            log = s2.tail_log(200)
            warn = log.count("AUTO_REFRESH of materialized view")
            print(f"auto failing: 50 statements in {dt:.3f}s user_errs={errs} auto_warn_lines={warn}", flush=True)
            # healthy view overhead 100 sequential selects with 0/1/50 matviews maybe later
        finally:
            s2.stop()
    finally:
        s.stop()

if __name__ == "__main__":
    main()
