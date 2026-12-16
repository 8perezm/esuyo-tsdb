#!/usr/bin/env python3
"""Differential fuzz: a matview must equal its defining query as of the last
REFRESH.  Every operation plan is generated once and applied identically to
the esuyo engine and to PostgreSQL 18.7, then es_mv is compared both to the
live defining query on esuyo and to PostgreSQL's REFRESH MATERIALIZED VIEW.

This branch poisons the published matview handle (R2-H1), so reads may need a
restart to rebuild the catalog; the read checkpoint retries boundedly.
"""
import argparse, json, os, pathlib, random, shutil, sys
from decimal import Decimal
from datetime import date, datetime, time as dtime

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from lib2 import Engine, pg_conn  # noqa: E402

LOG = pathlib.Path(os.environ.get("MV_LOG", str(HERE.parent.parent.parent / "diff_fuzz.jsonl")))
PROGRESS = pathlib.Path(os.environ.get("MV_PROGRESS", str(HERE.parent.parent.parent / "diff_fuzz.progress")))


def cval(v):
    if v is None:
        return "<NULL>"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, Decimal):
        s = ("%.8f" % float(v)).rstrip("0").rstrip(".")
        return s if s not in ("", "-0") else "0"
    if isinstance(v, float):
        s = ("%.8f" % v).rstrip("0").rstrip(".")
        return s if s not in ("", "-0") else "0"
    if isinstance(v, (datetime, date, dtime)):
        return v.isoformat()
    if isinstance(v, (list, tuple)):
        return "[" + ",".join(cval(x) for x in v) + "]"
    if isinstance(v, dict):
        return "{" + ",".join(str(k) + ":" + cval(x) for k, x in sorted(v.items())) + "}"
    return str(v)


def canon(rows):
    return sorted(tuple(cval(v) for v in r) for r in (rows or []))


SHAPES = [
    dict(name="simple", q="SELECT ts, sym, qty FROM t"),
    dict(name="grp_hour_sym", q="SELECT sym, date_trunc('hour', ts) AS b, SUM(qty) AS s, COUNT(*) AS c FROM t GROUP BY sym, date_trunc('hour', ts)"),
    dict(name="grp_bucket_first", q="SELECT date_trunc('hour', ts) AS b, SUM(qty) AS s, COUNT(*) AS c FROM t GROUP BY date_trunc('hour', ts)"),
    dict(name="grp_day", q="SELECT date_trunc('day', ts) AS d, SUM(qty) AS tot, COUNT(*) AS n FROM t GROUP BY date_trunc('day', ts)"),
    dict(name="distinct", q="SELECT DISTINCT sym FROM t"),
    dict(name="agg_sym", q="SELECT sym, SUM(qty) AS s, MIN(qty) AS mn, MAX(qty) AS mx, AVG(qty) AS av, COUNT(*) AS c FROM t GROUP BY sym"),
    dict(name="window", q="SELECT ts, sym, qty, SUM(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM t"),
    dict(name="filter", q="SELECT sym, SUM(qty) AS s, COUNT(*) AS c FROM t WHERE qty > 5 GROUP BY sym"),
    dict(name="nullgrp", q="SELECT sym, COUNT(*) AS c, SUM(qty) AS s FROM t GROUP BY sym"),
    dict(name="join", q="SELECT t.sym, d.label, SUM(t.qty) AS s FROM t JOIN dims d ON t.sym = d.sym GROUP BY t.sym, d.label",
         extra="CREATE TABLE dims (sym SYMBOL, label STRING); INSERT INTO dims VALUES ('AAA','alpha'),('BBB','beta'),('CCC','gamma');"),
]


def lit(s):
    return "'" + str(s).replace("'", "''") + "'"


def build_plan(rnd, idx):
    """Precompute the whole op sequence so es and PG get identical ops."""
    plan = []

    def insert_sql():
        rows = []
        for _ in range(rnd.randint(1, 8)):
            day = rnd.choice([11, 12])
            ts = "2026-12-%02d %02d:%02d:00" % (day, rnd.randrange(24), rnd.choice([0, 5, 15, 30, 45]))
            sym = rnd.choice(["AAA", "BBB", "CCC", None])
            qty = rnd.randint(1, 25)
            rows.append("(%s,%s,%d)" % (lit(ts), "NULL" if sym is None else lit(sym), qty))
        return "INSERT INTO t (ts, sym, qty) VALUES " + ",".join(rows)

    for _ in range(rnd.randint(1, 9)):
        kind = rnd.choice(["insert", "insert", "update", "delete", "truncate", "alter", "copy", "seal", "vacuum", "compress"])
        if kind == "insert":
            plan.append((kind, insert_sql(), False, True))
        elif kind == "update":
            plan.append((kind, "UPDATE t SET qty = qty + %d WHERE sym = %s" %
                         (rnd.randint(1, 30), lit(rnd.choice(["AAA", "BBB", "CCC"]))), False, True))
        elif kind == "delete":
            if rnd.random() < 0.5:
                sql = "DELETE FROM t WHERE sym = %s" % lit(rnd.choice(["AAA", "BBB", "CCC"]))
            else:
                sql = "DELETE FROM t WHERE ts < %s" % lit("2026-12-12 00:00:00")
            plan.append((kind, sql, False, True))
        elif kind == "truncate":
            plan.append((kind, "TRUNCATE t", False, True))
            plan.append(("insert", insert_sql(), False, True))
        elif kind == "alter":
            plan.append((kind, "ALTER TABLE t ADD COLUMN extra_%d INT DEFAULT 0" % (idx % 1000), True, True))
        elif kind == "copy":
            data = "".join("2026-12-1%d %02d:00:00\t%s\t%d\n" %
                           (rnd.choice([1, 2]), rnd.randrange(24), rnd.choice(["AAA", "BBB"]), rnd.randint(1, 20))
                           for _ in range(rnd.randint(2, 6)))
            plan.append((kind, ("COPY", data), False, True))
        else:  # physical-only ops: esuyo-only, optional
            sql = {"seal": "SEAL TABLE t", "vacuum": "VACUUM TABLE t", "compress": "COMPRESS TABLE t"}[kind]
            plan.append((kind, sql, True, False))
    return plan


def apply_plan(c, plan, es):
    for kind, stmt, optional, on_pg in plan:
        if not es and not on_pg:
            continue
        if isinstance(stmt, tuple):
            try:
                with c.cursor() as cur:
                    with cur.copy("COPY t (ts, sym, qty) FROM STDIN") as cp:
                        cp.write(stmt[1])
            except Exception as e:
                if not optional:
                    return str(e)
        else:
            try:
                c.execute(stmt)
            except Exception as e:
                if not optional and "already exists" not in str(e):
                    return stmt + " -> " + str(e)
    return None


def run_one(idx, seed, use_pg, logf):
    rnd = random.Random((seed << 20) ^ idx)
    shape = SHAPES[rnd.randrange(len(SHAPES))]
    plan = build_plan(rnd, idx)
    scripts = ["CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)"]
    scripts += [s.strip() for s in shape.get("extra", "").split(";") if s.strip()]
    mv_ddl = "CREATE MATERIALIZED VIEW mv AS " + shape["q"]
    live_sql = "SELECT * FROM (" + shape["q"] + ") z"

    eng = Engine("df_%d" % idx, fresh=True)
    try:
        c = eng.c
        for s in scripts:
            ok, e = _try(c, s)
            if not ok:
                return _rec(logf, idx, seed, shape["name"], "setup-fail", str(e), scripts + [x[1] for x in plan])
        ok, e = _try(c, mv_ddl)
        if not ok:
            return _rec(logf, idx, seed, shape["name"], "create-mv-fail", str(e), scripts + [mv_ddl])
        err = apply_plan(c, plan, True)
        if err:
            return _rec(logf, idx, seed, shape["name"], "op-fail", err, scripts + [x[1] for x in plan])
        ok, e = _try(c, "REFRESH MATERIALIZED VIEW mv")
        if not ok:
            return _rec(logf, idx, seed, shape["name"], "refresh-fail", str(e), scripts + [x[1] for x in plan])

        mv = ref = None
        read_err = None
        for attempt in range(8):
            eng.restart()
            c = eng.c
            try:
                mv = canon(c.execute("SELECT * FROM mv").fetchall())
                ref = canon(c.execute(live_sql).fetchall())
                read_err = None
                break
            except Exception as ex:
                read_err = str(ex)
        if read_err is not None:
            return _rec(logf, idx, seed, shape["name"], "read-fail", read_err, scripts + [x[1] for x in plan])
        if mv != ref:
            return _rec(logf, idx, seed, shape["name"], "MISMATCH-es-live",
                        "mv=%s live=%s" % (str(mv)[:600], str(ref)[:600]), scripts + [x[1] for x in plan])

        pg_ok = None
        if use_pg:
            try:
                pc = pg_conn()
                pc.autocommit = True
                try:
                    for s in ["DROP MATERIALIZED VIEW IF EXISTS mv", "DROP TABLE IF EXISTS t", "DROP TABLE IF EXISTS dims"]:
                        pc.execute(s)
                    pc.execute("CREATE TABLE t (ts timestamp, sym text, qty bigint)")
                    for s in [x for x in shape.get("extra", "").split(";") if x.strip()]:
                        pc.execute(s.replace("SYMBOL", "text").replace("STRING", "text"))
                    err = apply_plan(pc, plan, False)
                    if err:
                        return _rec(logf, idx, seed, shape["name"], "pg-op-fail", err, scripts + [x[1] for x in plan])
                    pc.execute(mv_ddl.replace("SYMBOL", "text").replace("STRING", "text"))
                    pgv = canon(pc.execute("SELECT * FROM mv").fetchall())
                    pg_ok = (mv == pgv)
                    if not pg_ok:
                        return _rec(logf, idx, seed, shape["name"], "MISMATCH-es-pg",
                                    "es=%s pg=%s" % (str(mv)[:600], str(pgv)[:600]), scripts + [x[1] for x in plan])
                finally:
                    pc.close()
            except Exception as ex:
                return _rec(logf, idx, seed, shape["name"], "pg-error", str(ex)[:300], [])
        return dict(result="ok", shape=shape["name"], pg=pg_ok)
    finally:
        eng.stop()
        shutil.rmtree(eng.srv.dir, ignore_errors=True)


def _try(c, sql):
    try:
        c.execute(sql)
        return True, None
    except Exception as e:
        try:
            c.rollback()
        except Exception:
            pass
        return False, e


def _rec(logf, idx, seed, shape, result, detail, repro):
    logf.write(json.dumps(dict(i=idx, seed=seed, shape=shape, result=result,
                               detail=detail, repro=repro), default=str) + "\n")
    logf.flush()
    return dict(result=result)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=1500)
    ap.add_argument("--start", type=int, default=0)
    ap.add_argument("--seed", type=int, default=20261216)
    ap.add_argument("--no-pg", action="store_true")
    a = ap.parse_args()
    LOG.parent.mkdir(parents=True, exist_ok=True)
    stats = dict(ok=0, mismatch=0, other=0, pg_ok=0, pg_skip=0)
    with LOG.open("a") as logf:
        for i in range(a.start, a.n):
            try:
                rec = run_one(i, a.seed, not a.no_pg, logf)
            except Exception as ex:
                rec = _rec(logf, i, a.seed, "harness", "harness-error", str(ex)[:200], [])
            if rec is None:
                rec = dict(result="harness-error")
            if rec["result"] == "ok":
                stats["ok"] += 1
                stats["pg_ok" if rec.get("pg") else "pg_skip"] += 1
            elif rec["result"].startswith("MISMATCH"):
                stats["mismatch"] += 1
            else:
                stats["other"] += 1
            if (i + 1) % 50 == 0:
                print("progress i=%d %s" % (i + 1, stats), flush=True)
                PROGRESS.write_text("i=%d %s\n" % (i + 1, stats))
    print("FINAL", stats, flush=True)
    PROGRESS.write_text("FINAL %s\n" % stats)


if __name__ == "__main__":
    main()
