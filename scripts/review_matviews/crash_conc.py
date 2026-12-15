#!/usr/bin/env python3
import sys, os, time, random, threading, pathlib
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted, WORK

def copy_rows(c, table, n, base=0, qty=1, tsv="2026-12-11 10:00:00"):
    # write batches of inserts via COPY for speed
    data = "".join(f"2026-12-11 {10 + (i%10):02d}:{(i//10)%60:02d}:{i%60:02d}\tS{i%7}\t{i+base}.0\t{qty}\n" for i in range(n))
    with c.cursor() as cur:
        with cur.copy(f"COPY {table} (ts, sym, px, qty) FROM STDIN") as cp:
            cp.write(data)

def check_state(c, mv, old_n, new_n):
    ok, r = try_sql(c, f"SELECT COUNT(*), COALESCE(SUM(CASE WHEN qty=1 THEN 1 ELSE 0 END),0), COALESCE(SUM(CASE WHEN qty=2 THEN 1 ELSE 0 END),0) FROM {mv}")
    if not ok:
        return ("missing", str(r))
    cnt, c1, c2 = map(int, r[0])
    if (cnt, c1, c2) in [(old_n, old_n, 0), (old_n+new_n, old_n, new_n)]:
        return ("ok", (cnt, c1, c2))
    return ("BAD", (cnt, c1, c2))

def crash_refresh():
    random.seed(1234)
    srv = Server("crashref", extra_args=["--statement-timeout-ms", "30000"])
    old_n, new_n = 5000, 20000
    try:
        c = srv.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        copy_rows(c, "t", old_n, 0, 1)
        q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, px, qty FROM t")
        # measure clean refresh duration
        copy_rows(c, "t", new_n, old_n, 2)
        t0=time.time(); q(c, "REFRESH MATERIALIZED VIEW mv"); dur=time.time()-t0
        print(f"clean refresh duration {dur:.3f}s rows={old_n+new_n}", flush=True)
        # reset: drop mv, create fresh old generation
        q(c, "DROP MATERIALIZED VIEW mv"); q(c, "TRUNCATE t")
        copy_rows(c, "t", old_n, 0, 1)
        q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, px, qty FROM t")
        copy_rows(c, "t", new_n, old_n, 2)
        outcomes = []
        for it in range(12):
            # ensure pre-state old for each iteration by recreating from scratch
            if it > 0:
                # if previous refresh landed new, drop/recreate; TRUNCATE t then old
                q(c, "DROP MATERIALIZED VIEW IF EXISTS mv")
                q(c, "TRUNCATE t")
                copy_rows(c, "t", old_n, 0, 1)
                q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, px, qty FROM t")
                copy_rows(c, "t", new_n, old_n, 2)
            delay = random.uniform(0.002, max(0.01, dur*1.1))
            res = {}
            def do_ref():
                cc = srv.conn()
                try:
                    try_sql(cc, "REFRESH MATERIALIZED VIEW mv")
                finally:
                    try: cc.close()
                    except Exception: pass
            th = threading.Thread(target=do_ref); th.start()
            time.sleep(delay)
            srv.kill9()
            th.join(timeout=5)
            c = srv.restart()
            st = check_state(c, "mv", old_n, new_n)
            # inspect leftover table dirs
            leftovers = [str(p) for p in srv.dir.rglob("*__mvstage*")]
            print(f"kill {it} delay={delay:.3f} state={st} staging_left={len(leftovers)}", flush=True)
            outcomes.append((st[0], len(leftovers), st[1] if st[0]!='ok' else ''))
            if st[0] != "ok" or leftovers:
                print("  BAD STATE:", st, leftovers[:5], flush=True)
        print("CRASH REFRESH SUMMARY:", outcomes, flush=True)
    finally:
        srv.stop()

def crash_ddl():
    random.seed(77)
    srv = Server("crashddl")
    try:
        c = srv.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        copy_rows(c, "t", 2000, 0, 1)
        for op, ddl in [
            ("CREATE", "CREATE MATERIALIZED VIEW mvc AS SELECT ts, sym, px, qty FROM t"),
            ("RENAME", "ALTER MATERIALIZED VIEW mvc RENAME TO mvr"),
            ("DROP", "DROP MATERIALIZED VIEW mvr"),
        ]:
            for it in range(4):
                # reset to state with mvc or mvr depending op
                c = srv.conn()
                try_sql(c, "DROP MATERIALIZED VIEW IF EXISTS mvc")
                try_sql(c, "DROP MATERIALIZED VIEW IF EXISTS mvr")
                if op == "CREATE":
                    pass
                elif op == "RENAME":
                    try_sql(c, "CREATE MATERIALIZED VIEW mvc AS SELECT ts, sym, px, qty FROM t")
                else:
                    try_sql(c, "CREATE MATERIALIZED VIEW mvr AS SELECT ts, sym, px, qty FROM t")
                delay = random.uniform(0.001, 0.08)
                th = threading.Thread(target=lambda ddl=ddl: try_sql(srv.conn(), ddl)); th.start()
                time.sleep(delay); srv.kill9(); th.join(timeout=5)
                c = srv.restart()
                names = []
                for nm in ("mvc", "mvr"):
                    ok, r = try_sql(c, f"SELECT COUNT(*) FROM {nm}")
                    if ok: names.append((nm, int(r[0][0])))
                leftovers = [str(p) for p in srv.dir.rglob("*__mvstage*")]
                print(f"DDL {op} iter {it} delay={delay:.3f} views={names} staging_left={len(leftovers)}", flush=True)
                if leftovers: print("  leftovers:", leftovers[:5], flush=True)
    finally:
        srv.stop()

def concurrent_refresh():
    srv = Server("conc")
    try:
        c = srv.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        copy_rows(c, "t", 1000, 0, 1)
        q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        errs = []
        stop = threading.Event()
        def writer():
            cc = srv.conn()
            i = 0
            while not stop.is_set():
                try:
                    try_sql(cc, f"INSERT INTO t VALUES ('2026-12-11 10:{i%60:02d}:00','S{i%5}',{i}.0,1)")
                    i += 1
                except Exception as e:
                    errs.append(("writer", str(e))); break
            cc.close()
        def refresher(wid):
            cc = srv.conn()
            for i in range(30):
                ok, r = try_sql(cc, "REFRESH MATERIALIZED VIEW mv" if wid==0 else "REFRESH MATERIALIZED VIEW CONCURRENTLY mv")
                if not ok: errs.append((f"ref{wid}", getattr(r,'sqlstate',None), str(r)))
            cc.close()
        wt = threading.Thread(target=writer); wt.start()
        rts = [threading.Thread(target=refresher, args=(i,)) for i in range(2)]
        for t_ in rts: t_.start()
        for t_ in rts: t_.join()
        stop.set(); wt.join()
        # final settle refresh then compare
        ok, r = try_sql(c, "REFRESH MATERIALIZED VIEW mv")
        live = rows_sorted(c, "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        mv = rows_sorted(c, "SELECT * FROM mv")
        print(f"concurrent refresh errors={len(errs)} first={errs[:3]} final_match={live==mv} rows={len(live)}", flush=True)
        if live != mv:
            print("  live:", live[:5], "\n  mv:", mv[:5], flush=True)
    finally:
        srv.stop()

if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv)>1 else "all"
    if which in ("all","refresh"): crash_refresh()
    if which in ("all","ddl"): crash_ddl()
    if which in ("all","conc"): concurrent_refresh()
