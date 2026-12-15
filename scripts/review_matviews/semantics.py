#!/usr/bin/env python3
import sys, os, traceback
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, try_sql, q, rows_sorted

PGPORT = int(os.environ.get("PGPORT", "19720"))

def state(e):
    if e is None: return ""
    return f"{getattr(e,'sqlstate',None)} {str(e).splitlines()[0][:180]}"

def run(c, sql):
    try:
        cur = c.cursor(); cur.execute(sql)
        if cur.description:
            return ("OK", cur.fetchall())
        return ("OK", None)
    except Exception as e:
        try: c.rollback()
        except Exception: pass
        return ("ERR", state(e))

def compare(name, pgc, ec, sql, skip_ok_rows=True):
    p = run(pgc, sql); e = run(ec, sql)
    if p[0] == e[0] and ((p[0] == "ERR" and p[1].split()[0] == (e[1].split()[0] if e[1] else "")) or (p[0] == "OK" and (skip_ok_rows or p[1] == e[1]))):
        print(f"[SAME] {name}: {p[0]} {p[1] if p[0]=='ERR' else ''}".rstrip(), flush=True)
        return p, e, True
    print(f"[DIFF] {name}\n   SQL: {sql}\n   PG : {p}\n   ES : {e}", flush=True)
    return p, e, False

def main():
    srv = Server("semantics")
    pgc = None
    try:
        ec = srv.conn()
        import psycopg
        pgc = psycopg.connect(host="127.0.0.1", port=PGPORT, user="postgres", dbname="postgres", autocommit=True)
        for t in ["mv","mv2","c1","parent","child","v1","v2","t","t2","\"MyMV\"","public.mv"]:
            run(pgc, f"DROP MATERIALIZED VIEW IF EXISTS {t} CASCADE")
            run(pgc, f"DROP VIEW IF EXISTS {t} CASCADE")
            run(pgc, f"DROP TABLE IF EXISTS {t} CASCADE")
            run(ec, f"DROP MATERIALIZED VIEW IF EXISTS {t} CASCADE")
            run(ec, f"DROP VIEW IF EXISTS {t}")
            run(ec, f"DROP TABLE IF EXISTS {t} CASCADE")
        # common setup
        run(pgc, "CREATE TABLE t (ts TIMESTAMP, sym TEXT, qty BIGINT)")
        run(pgc, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5),('2026-12-11 10:45:00','BBB',7)")
        run(ec, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        run(ec, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5),('2026-12-11 10:45:00','BBB',7)")
        Q = "SELECT date_trunc('hour', ts) AS b, sym, SUM(qty) AS s, COUNT(*) AS c FROM t GROUP BY date_trunc('hour', ts), sym"

        # 1. WITH NO DATA / select / refresh unpopulated
        compare("create WITH NO DATA", pgc, ec, f"CREATE MATERIALIZED VIEW mv AS {Q} WITH NO DATA")
        compare("select unpopulated", pgc, ec, "SELECT * FROM mv")
        compare("refresh unpopulated", pgc, ec, "REFRESH MATERIALIZED VIEW mv")
        compare("select populated", pgc, ec, "SELECT * FROM mv")
        compare("refresh WITH NO DATA", pgc, ec, "REFRESH MATERIALIZED VIEW mv WITH NO DATA")
        compare("select after WITH NO DATA", pgc, ec, "SELECT * FROM mv")
        compare("refresh again", pgc, ec, "REFRESH MATERIALIZED VIEW mv")
        compare("refresh CONCURRENTLY no unique index", pgc, ec, "REFRESH MATERIALIZED VIEW CONCURRENTLY mv")

        # 2. IF NOT EXISTS / duplicates / missing
        compare("create duplicate", pgc, ec, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        compare("create duplicate IF NOT EXISTS", pgc, ec, f"CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS {Q}")
        compare("refresh missing", pgc, ec, "REFRESH MATERIALIZED VIEW nope")
        compare("drop missing", pgc, ec, "DROP MATERIALIZED VIEW nope")
        compare("drop missing IF EXISTS", pgc, ec, "DROP MATERIALIZED VIEW IF EXISTS nope")
        compare("drop table on matview", pgc, ec, "DROP TABLE mv")
        compare("refresh plain table", pgc, ec, "REFRESH MATERIALIZED VIEW t")

        # 3. write refusal 42809
        compare("insert into mv", pgc, ec, "INSERT INTO mv VALUES ('2026-12-11 10:15:00','AAA',1,1)")
        compare("update mv", pgc, ec, "UPDATE mv SET sym = 'ZZ'")
        compare("delete mv", pgc, ec, "DELETE FROM mv")
        compare("truncate mv", pgc, ec, "TRUNCATE mv")
        compare("alter table mv rename", pgc, ec, "ALTER TABLE mv RENAME TO mvx")
        compare("alter table mv add column", pgc, ec, "ALTER TABLE mv ADD COLUMN zz INTEGER")
        compare("alter mv rename", pgc, ec, "ALTER MATERIALIZED VIEW mv RENAME TO mv2")
        compare("alter mv rename back", pgc, ec, "ALTER MATERIALIZED VIEW mv2 RENAME TO mv")

        # 4. dependencies: drop table refused / cascade
        run(ec, "DROP MATERIALIZED VIEW IF EXISTS parent CASCADE"); run(pgc, "DROP MATERIALIZED VIEW IF EXISTS parent CASCADE")
        run(ec, "DROP MATERIALIZED VIEW IF EXISTS child CASCADE"); run(pgc, "DROP MATERIALIZED VIEW IF EXISTS child CASCADE")
        compare("create parent", pgc, ec, "CREATE MATERIALIZED VIEW parent AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        compare("create child", pgc, ec, "CREATE MATERIALIZED VIEW child AS SELECT sym, SUM(s) AS ss FROM parent GROUP BY sym")
        compare("drop parent with dependent", pgc, ec, "DROP MATERIALIZED VIEW parent")
        # recreate if esuyo dropped parent (bug)
        run(ec, "DROP MATERIALIZED VIEW IF EXISTS parent CASCADE"); run(pgc, "DROP MATERIALIZED VIEW IF EXISTS parent CASCADE")
        run(ec, "DROP MATERIALIZED VIEW IF EXISTS child CASCADE"); run(pgc, "DROP MATERIALIZED VIEW IF EXISTS child CASCADE")
        run(pgc, "CREATE MATERIALIZED VIEW parent AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        run(ec, "CREATE MATERIALIZED VIEW parent AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        run(pgc, "CREATE MATERIALIZED VIEW child AS SELECT sym, SUM(s) AS ss FROM parent GROUP BY sym")
        run(ec, "CREATE MATERIALIZED VIEW child AS SELECT sym, SUM(s) AS ss FROM parent GROUP BY sym")
        compare("drop parent CASCADE", pgc, ec, "DROP MATERIALIZED VIEW parent CASCADE")
        compare("child gone after cascade", pgc, ec, "SELECT * FROM child")

        # 5. rename dependency
        run(ec, "DROP MATERIALIZED VIEW IF EXISTS parent CASCADE"); run(pgc, "DROP MATERIALIZED VIEW IF EXISTS parent CASCADE")
        run(ec, "DROP MATERIALIZED VIEW IF EXISTS child CASCADE"); run(pgc, "DROP MATERIALIZED VIEW IF EXISTS child CASCADE")
        run(pgc, "CREATE MATERIALIZED VIEW parent AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        run(ec, "CREATE MATERIALIZED VIEW parent AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        run(pgc, "CREATE MATERIALIZED VIEW child AS SELECT sym, SUM(s) AS ss FROM parent GROUP BY sym")
        run(ec, "CREATE MATERIALIZED VIEW child AS SELECT sym, SUM(s) AS ss FROM parent GROUP BY sym")
        compare("rename parent", pgc, ec, "ALTER MATERIALIZED VIEW parent RENAME TO parent2")
        compare("refresh child after parent rename", pgc, ec, "REFRESH MATERIALIZED VIEW child")
        compare("child rows after rename", pgc, ec, "SELECT * FROM child ORDER BY 1")

        # 6. drop source table refusals / cascade
        run(ec, "DROP MATERIALIZED VIEW IF EXISTS mv CASCADE"); run(pgc, "DROP MATERIALIZED VIEW IF EXISTS mv CASCADE")
        run(pgc, f"CREATE MATERIALIZED VIEW mv AS {Q}"); run(ec, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        compare("drop source table", pgc, ec, "DROP TABLE t")
        # don't actually cascade t yet; test on clone table
        run(pgc, "DROP TABLE IF EXISTS t2 CASCADE"); run(ec, "DROP TABLE IF EXISTS t2 CASCADE")
        run(pgc, "CREATE TABLE t2 (a INT, b INT)"); run(ec, "CREATE TABLE t2 (a LONG, b LONG)")
        run(pgc, "INSERT INTO t2 VALUES (1,2)"); run(ec, "INSERT INTO t2 VALUES (1,2)")
        run(pgc, "CREATE MATERIALIZED VIEW mv2 AS SELECT a, SUM(b) AS s FROM t2 GROUP BY a"); run(ec, "CREATE MATERIALIZED VIEW mv2 AS SELECT a, SUM(b) AS s FROM t2 GROUP BY a")
        compare("drop source table cascade", pgc, ec, "DROP TABLE t2 CASCADE")
        compare("mv2 gone after cascade", pgc, ec, "SELECT * FROM mv2")

        # 7. collisions
        for name, sql in [
            ("mv name = table", "CREATE MATERIALIZED VIEW t AS SELECT 1"),
            ("mv name = view", "CREATE MATERIALIZED VIEW v1 AS SELECT 1"),
        ]:
            if name == "mv name = view":
                run(pgc, "CREATE VIEW v1 AS SELECT 1 AS x"); run(ec, "CREATE VIEW v1 AS SELECT 1")
            compare(name, pgc, ec, sql)
        compare("create view on mv name", pgc, ec, "CREATE VIEW v2 AS SELECT * FROM mv")

        # 8. quoted/mixed-case names
        compare("quoted create", pgc, ec, "CREATE MATERIALIZED VIEW \"MyMV\" AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        compare("quoted select exact", pgc, ec, "SELECT * FROM \"MyMV\" ORDER BY 1")
        compare("quoted refresh", pgc, ec, "REFRESH MATERIALIZED VIEW \"MyMV\"")
        compare("quoted select lower", pgc, ec, "SELECT * FROM mymv")
        compare("quoted drop", pgc, ec, "DROP MATERIALIZED VIEW \"MyMV\"")

        # 9. schema-qualified names
        compare("schema-qualified create", pgc, ec, "CREATE MATERIALIZED VIEW public.mvq AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        compare("schema-qualified select", pgc, ec, "SELECT * FROM public.mvq ORDER BY 1")

        # 10. CREATE INDEX on matview
        compare("create index on mv", pgc, ec, "CREATE INDEX mvidx ON mv (sym)")
        compare("query indexed matview", pgc, ec, "SELECT * FROM mv WHERE sym='AAA'")
        compare("drop index", pgc, ec, "DROP INDEX mvidx")

        # 11. views/matviews over things & query shapes
        run(pgc, "DROP VIEW IF EXISTS vv"); run(ec, "DROP VIEW IF EXISTS vv")
        compare("create matview of join", pgc, ec, "CREATE MATERIALIZED VIEW mj AS SELECT a.sym, SUM(b.qty) AS s FROM t a JOIN t b ON a.sym=b.sym GROUP BY a.sym")
        if run(pgc, "SELECT 1")[0] == "OK":
            pass
        # PG/esuyo cannot share SAMPLE BY output table names? mj uses t only & join sources 2 => full path
        compare("select join matview", pgc, ec, "SELECT * FROM mj ORDER BY 1")
        compare("create matview with LIMIT/ORDER BY", pgc, ec, "CREATE MATERIALIZED VIEW ml AS SELECT sym, qty FROM t ORDER BY qty DESC LIMIT 1")
        compare("select limit matview", pgc, ec, "SELECT * FROM ml")
        compare("create matview with window", pgc, ec, "CREATE MATERIALIZED VIEW mw AS SELECT sym, ROW_NUMBER() OVER (ORDER BY sym) AS rn FROM t")
        compare("select window matview", pgc, ec, "SELECT * FROM mw ORDER BY 1")
        run(pgc, "CREATE VIEW vv AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym"); run(ec, "CREATE VIEW vv AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        compare("matview over view", pgc, ec, "CREATE MATERIALIZED VIEW mvv AS SELECT sym, SUM(s) AS ss FROM vv GROUP BY sym")
        compare("select matview over view", pgc, ec, "SELECT * FROM mvv ORDER BY 1,2")
        compare("view over matview", pgc, ec, "CREATE VIEW vm AS SELECT * FROM mj")
        compare("select view over matview", pgc, ec, "SELECT * FROM vm ORDER BY 1,2")
    finally:
        srv.stop()

if __name__ == "__main__":
    main()

