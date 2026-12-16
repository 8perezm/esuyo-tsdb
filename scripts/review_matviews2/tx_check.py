#!/usr/bin/env python3
"""Transactions / protocol / client-reflection checks for matviews."""
import os, pathlib, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lib2 import Engine  # noqa: E402

ROOT = pathlib.Path(os.environ.get("MV_ROOT", str(pathlib.Path(__file__).resolve().parent.parent.parent)))
PSQL = pathlib.Path(os.environ.get("PSQL", str(pathlib.Path.home() / "bench/tools/psql-inst/usr/lib/postgresql/16/bin/psql")))
LIBDIR = pathlib.Path.home() / "bench/tools/psql-inst/usr/lib/x86_64-linux-gnu"
Q = "SELECT sym, SUM(qty) AS s FROM t GROUP BY sym"


def sqlstate(e):
    return getattr(e, "sqlstate", None)


def R(e, sql):
    """Read, restarting the catalog on the R2-H1 stale-handle error."""
    for _ in range(10):
        try:
            return e.c.execute(sql).fetchall()
        except Exception as ex:
            if "stale handle" not in str(ex):
                return [("ERR", str(ex)[:160])]
            e.restart()
    return [("ERR", "persistent stale handle")]


def main():
    e = Engine("txcheck", fresh=True)
    try:
        e.c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        e.c.execute("INSERT INTO t (ts,sym,qty) VALUES ('2026-12-11 10:00:00','AAA',5)")
        e.c.execute("CREATE MATERIALIZED VIEW mv AS " + Q)
        print("mv initial:", R(e, "SELECT * FROM mv"), flush=True)

        # Control: plain INSERT in an explicit transaction rolls back.
        cc = e.conn()
        cc.execute("BEGIN")
        cc.execute("INSERT INTO t (ts,sym,qty) VALUES ('2026-12-11 11:00:00','BBB',7)")
        cc.execute("ROLLBACK")
        print("control rollback:", e.c.execute("SELECT sym,qty FROM t ORDER BY sym").fetchall(), flush=True)

        for label, stmt in [
            ("REFRESH", "REFRESH MATERIALIZED VIEW mv"),
            ("CREATE", "CREATE MATERIALIZED VIEW txmv AS " + Q),
            ("DROP", "DROP MATERIALIZED VIEW mv"),
            ("ALTER", "ALTER MATERIALIZED VIEW mv RENAME TO mv_renamed"),
        ]:
            cc = e.conn()
            cc.execute("BEGIN")
            cc.execute("INSERT INTO t (ts,sym,qty) VALUES ('2026-12-11 12:00:00','CCC',9)")
            err = None
            try:
                cc.execute(stmt)
            except Exception as ex:
                err = ex
            cc.execute("ROLLBACK")
            cc.close()
            print("%s-in-tx: err=%s sqlstate=%s" % (label, str(err)[:130] if err else None,
                                                     sqlstate(err) if err else None), flush=True)
            print("   after-rollback t:", e.c.execute("SELECT sym,qty FROM t ORDER BY sym").fetchall(), flush=True)
            if label == "REFRESH":
                print("   mv intact:", R(e, "SELECT * FROM mv"), flush=True)
            if label == "CREATE":
                try:
                    e.c.execute("SELECT * FROM txmv")
                    print("   txmv PERSISTED (bad)", flush=True)
                except Exception as ex:
                    print("   txmv absent:", str(ex)[:90], flush=True)

        # Extended protocol / named prepared statement (psycopg prepare_threshold=0).
        import psycopg
        with psycopg.connect(e.dsn(), autocommit=True, prepare_threshold=0) as pc:
            for i in range(6):
                try:
                    pc.execute("SELECT sym, SUM(qty) AS s FROM t GROUP BY sym", prepare=True).fetchall()
                    print("prepared-select %d OK" % i, flush=True)
                except Exception as ex:
                    print("prepared-select %d ERR" % i, str(ex)[:110], flush=True)
            try:
                pc.execute("REFRESH MATERIALIZED VIEW mv", prepare=True)
                print("prepared REFRESH: OK", flush=True)
            except Exception as ex:
                print("prepared REFRESH: ERR", str(ex)[:130], "sqlstate", sqlstate(ex), flush=True)

        # psql reflection.
        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = str(LIBDIR) + ":" + env.get("LD_LIBRARY_PATH", "")
        for label, sql in [("\\dm+", "\\dm+"), ("\\d+ mv", "\\d+ mv"),
                           ("pg_matviews", "SELECT matviewname,ispopulated,definition FROM pg_matviews"),
                           ("pg_class", "SELECT relname,relkind,relispopulated FROM pg_class WHERE relkind='m'")]:
            try:
                out = subprocess.run([str(PSQL), e.dsn(), "-P", "pager=off", "-c", sql],
                                     env=env, capture_output=True, text=True, timeout=20)
                print("psql %s: rc=%d out=%s err=%s" % (label, out.returncode,
                                                        out.stdout.strip()[:300], out.stderr.strip()[:120]), flush=True)
            except Exception as ex:
                print("psql ERR", str(ex)[:150], flush=True)
    finally:
        e.stop()


if __name__ == "__main__":
    main()
