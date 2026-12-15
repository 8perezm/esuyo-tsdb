#!/usr/bin/env python3
import sys, os, time, threading, pathlib, random
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def copy_rows(c, n, base=0, qty=1):
    data = "".join(f"2026-12-11 {10 + (i%10):02d}:{(i//10)%60:02d}:{i%60:02d}\tS{i%7}\t{i+base}.0\t{qty}\n" for i in range(n))
    with c.cursor() as cur:
        with cur.copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
            cp.write(data)

def readers_during_refresh():
    srv = Server("readers")
    try:
        c = srv.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        copy_rows(c, 3000, 0, 1)
        q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, px, qty FROM t")
        copy_rows(c, 15000, 3000, 2)
        stop = threading.Event()
        errors = []
        counts = []
        def reader(i):
            cc = srv.conn()
            while not stop.is_set():
                ok, r = try_sql(cc, "SELECT COUNT(*), SUM(qty) FROM mv")
                if not ok:
                    errors.append((getattr(r,'sqlstate',None), str(r).splitlines()[0]))
                else:
                    counts.append(tuple(r[0]))
            cc.close()
        ths = [threading.Thread(target=reader, args=(i,)) for i in range(3)]
        for th in ths: th.start()
        for i in range(20):
            ok, r = try_sql(c, "REFRESH MATERIALIZED VIEW mv")
            if not ok: errors.append(("refresh", getattr(r,'sqlstate',None), str(r).splitlines()[0]))
        stop.set()
        for th in ths: th.join()
        print(f"readers during refresh: reads={len(counts)} distinct={sorted(set(counts))[:5]} errors={len(errors)} sample={errors[:5]}", flush=True)
    finally:
        srv.stop()

def orphan_create():
    random.seed(5)
    for it in range(6):
        srv = Server(f"orph{it}")
        try:
            c = srv.conn()
            q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            copy_rows(c, 8000, 0, 1)
            th = threading.Thread(target=lambda: try_sql(srv.conn(), "CREATE MATERIALIZED VIEW mvc AS SELECT ts, sym, px, qty FROM t"))
            th.start(); time.sleep(random.uniform(0.005, 0.06)); srv.kill9(); th.join(timeout=5)
            c = srv.restart()
            okmv = try_sql(c, "SELECT COUNT(*) FROM mvc")
            print(f"orphan iter {it}: mv_ok={okmv[0]} res={okmv[1] if okmv[0] else str(okmv[1]).splitlines()[0]}", flush=True)
            # filesystem staging entries
            entries = []
            for p in srv.dir.rglob("*"):
                if "__mvstage" in p.name:
                    entries.append((str(p.relative_to(srv.dir)), "dir" if p.is_dir() else f"file {p.stat().st_size}"))
            print("  staging entries:", entries[:12], "total", len(entries), flush=True)
            log = srv.tail_log(100)
            print("  log orphan warning:", log.count("orphaned materialized-view staging"), flush=True)
            # registered relations containing __mvstage
            print("  pg_class staging:", try_sql(c, "SELECT relname FROM pg_class WHERE relname LIKE '__mvstage%'"), flush=True)
        finally:
            srv.stop()

def concurrent_incremental():
    # reproduce io error with concurrent refreshes + slow-ish reader
    srv = Server("concref")
    try:
        c = srv.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        copy_rows(c, 10000, 0, 1)
        q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        errs = []
        def ref(i):
            cc = srv.conn()
            for j in range(20):
                ok, r = try_sql(cc, "REFRESH MATERIALIZED VIEW mv")
                if not ok: errs.append((getattr(r,'sqlstate',None), str(r).splitlines()[0]))
            cc.close()
        # writer appends tiny rows so incremental path exercises CTAS + merge
        stop = threading.Event()
        def wr():
            cc = srv.conn(); k=0
            while not stop.is_set():
                try_sql(cc, f"INSERT INTO t VALUES ('2026-12-11 10:{k%60:02d}:00','S{k%3}',1.0,{k})")
                k+=1
            cc.close()
        ths=[threading.Thread(target=ref,args=(i,)) for i in range(4)]
        wt=threading.Thread(target=wr); wt.start()
        for th in ths: th.start()
        for th in ths: th.join()
        stop.set(); wt.join()
        print(f"concurrent incremental errs={len(errs)} sample={errs[:8]}", flush=True)
    finally:
        srv.stop()

if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv)>1 else "all"
    if which in ("all","readers"): readers_during_refresh()
    if which in ("all","orphans"): orphan_create()
    if which in ("all","concref"): concurrent_incremental()
