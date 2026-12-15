#!/usr/bin/env python3
import sys, os, time, subprocess, pathlib
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted, WORK

PSQL = pathlib.Path.home() / "bench" / "tools" / "pgserver" / "usr" / "lib" / "postgresql" / "18" / "bin" / "psql"

def psql(port, *args, timeout=20):
    env = dict(os.environ)
    env["LD_LIBRARY_PATH"] = str(pathlib.Path.home()/"bench"/"tools"/"pgserver"/"usr"/"lib"/"x86_64-linux-gnu") + ":" + env.get("LD_LIBRARY_PATH","")
    p = subprocess.run([str(PSQL), "-X", "-h", "127.0.0.1", "-p", str(port), "-U", "esuyo", "-d", "esuyo", "-P", "pager=off"] + list(args), capture_output=True, text=True, timeout=timeout, env=env)
    return p.returncode, (p.stdout or "") + (p.stderr or "")

def catalogs():
    print("=== CATALOG / PSQL ===", flush=True)
    s = Server("cat")
    try:
        c = s.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        q(c, "CREATE MATERIALIZED VIEW unpop AS SELECT * FROM t WITH NO DATA")
        q(c, 'CREATE MATERIALIZED VIEW "MyMV" AS SELECT * FROM t')
        q(c, "CREATE VIEW v AS SELECT * FROM mv")
        q(c, "CREATE INDEX mv_idx ON mv (sym)")
        for sql in [
            "SELECT matviewname, schemaname, ispopulated, definition FROM pg_matviews ORDER BY 1",
            "SELECT relname, relkind, relispopulated, relhasindex, reltuples FROM pg_class WHERE relname IN ('t','mv','unpop','MyMV','v') ORDER BY 1",
            "SELECT table_name, table_type, is_insertable_into FROM information_schema.tables WHERE table_name IN ('t','mv','unpop','MyMV','v') ORDER BY 1",
            "SELECT table_name, column_name, data_type, ordinal_position FROM information_schema.columns WHERE table_name='mv' ORDER BY ordinal_position",
            "SELECT classid::regclass, objid, refobjid, deptype FROM pg_depend LIMIT 10",
            "SELECT indexname, tablename, indexdef FROM pg_indexes WHERE tablename='mv'",
            "SELECT count(*) FROM pg_matviews",
            "SELECT viewname FROM pg_views ORDER BY 1",
            "SELECT * FROM pg_matviews WHERE matviewname='mv'",
        ]:
            ok, r = try_sql(c, sql)
            print("SQL:", sql, "\n  =>", ok, r if ok else (getattr(r,'sqlstate',None), str(r).splitlines()[0]), flush=True)
        for cmd in [["-c", "\\dm"], ["-c", "\\dt"], ["-c", "\\d+ mv"], ["-c", "\\d mv"], ["-c", "\\dv"]]:
            rc, out = psql(s.port, *cmd)
            print("PSQL", cmd[-1], "rc=", rc, "\n" + out[:1600], flush=True)
    finally:
        s.stop()

def auto_overhead():
    print("=== AUTO_REFRESH / OVERHEAD ===", flush=True)
    for n in (0, 1, 20, 100):
        s = Server(f"ovh{n}")
        try:
            c = s.conn()
            q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
            q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
            for i in range(n):
                q(c, f"CREATE MATERIALIZED VIEW mv{i} AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
            # warm
            for i in range(5): q(c, "SELECT 1")
            t0 = time.time()
            for i in range(300):
                cur = c.cursor(); cur.execute("SELECT 1"); cur.fetchall()
            dt = time.time()-t0
            print(f" matviews={n}: 300 SELECT 1 in {dt*1000:.1f}ms ({dt*1000/300:.3f} ms/stmt)", flush=True)
        finally:
            s.stop()
    # failing auto-refresh log rate
    s = Server("autofail")
    try:
        c = s.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
        q(c, "ALTER TABLE t DROP COLUMN qty")
        time.sleep(1.3)
        n_selects = 100
        times = []
        for i in range(n_selects):
            t0=time.time(); ok, r = try_sql(c, "SELECT 1"); times.append(time.time()-t0)
        time.sleep(0.5)
        log = s.log.read_text(errors="replace")
        warns = log.count("AUTO_REFRESH of materialized view")
        print(f" invalid auto view: {n_selects} selects, warnings={warns}, total_select_time={sum(times)*1000:.1f}ms max={max(times)*1000:.1f}ms", flush=True)
        # healthy auto view overhead with interval 0? AUTO_REFRESH = '1s'; after wait triggers refresh on first select then not again
        s2 = Server("autohealthy")
        try:
            cc = s2.conn()
            q(cc, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
            q(cc, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
            q(cc, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
            for i in range(50):
                cc.cursor().execute("INSERT INTO t VALUES ('2026-12-11 10:20:00','AAA',1)")
                cc.cursor().execute("SELECT 1")
                cc.cursor().fetchall()
                time.sleep(0.05)
            log = s2.log.read_text(errors="replace")
            print(" healthy auto view log lines with AUTO_REFRESH:", log.count("AUTO_REFRESH"), flush=True)
        finally:
            s2.stop()
    finally:
        s.stop()

if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv)>1 else "all"
    if which in ("all","cat"): catalogs()
    if which in ("all","ovh"): auto_overhead()
