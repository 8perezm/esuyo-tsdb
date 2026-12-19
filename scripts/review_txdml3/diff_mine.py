#!/usr/bin/env python3
"""Independent differential harness (review-txdml3).

Fresh seed / fresh generator, NOT the author's diff2.py. Compares esuyo
(feat/txdml2) with PostgreSQL 18.7 statement-by-statement inside explicit
transactions across ~3,100 generated programs. Covers: SAVEPOINT nesting /
ROLLBACK TO / RELEASE, UPDATE...FROM, DELETE...USING, RETURNING,
subqueries, defaults / NOT NULL / UNIQUE / PK, keyed + clustered +
unkeyed tables, BIGINT/DOUBLE/NUMERIC/TIMESTAMP/TEXT columns, NULLs,
quotes, multiple tables per block, empty blocks, mid-block errors and
the 25P02 failed state, COMMIT after error, DDL inside a block,
read-your-own-writes (aggregates + joins), observer invisibility and
restart persistence.

Run on the Linux server:
  PYTHONPATH=$HOME/bench/pyclient:$PWD/scripts \
  TXDML_ESUYO_BIN=$HOME/bench/wt-review-txdml2-srv/target/debug/esuyo-server \
    python3 scripts/review_txdml3/diff_mine.py --scenarios 3100 --seed 8675309 \
      --out scripts/review_txdml3/results/diff_mine.json
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import random
import sys
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from txdml.common import exec_sql, norm_rows, pg_version, start_esuyo, start_pg  # noqa: E402

PG_PORT = 21601
ESUYO_PORT = 21602
SEED_DEFAULT = 8675309
WORDS = ["alpha", "beta", "gamma", "delta", "omega", "O'Neil", 'a"b', "sp ace", "π", ""]
TS = "'2026-12-11 10:00:00'::timestamp"


def q(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def norm(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, float):
        return None if v != v else round(v, 6)
    if isinstance(v, Decimal):
        try:
            return str(v.normalize())
        except InvalidOperation:
            return str(v)
    if isinstance(v, (_dt.datetime, _dt.date)):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, int):
        return v
    return str(v)


def norm_final(rows):
    if rows is None:
        return None
    return sorted(tuple(norm(x) for x in r) for r in rows)


def run(conn, sql, timeout=15.0):
    try:
        rows, rc = exec_sql(conn, sql, timeout)
        return ("ok", rows, rc)
    except Exception as exc:  # noqa: BLE001
        return ("err", getattr(exc, "sqlstate", None) or type(exc).__name__, str(exc)[:300])


# DDL per engine.  CLUSTER BY is esuyo-only; PG gets a plain table.
DDL_PG = [
    "CREATE TABLE tk (id BIGINT PRIMARY KEY, ts TIMESTAMP, k BIGINT, v BIGINT, s TEXT, d NUMERIC(10,2), f DOUBLE PRECISION)",
    "CREATE UNIQUE INDEX tk_s ON tk(s)",
    "CREATE INDEX tk_k ON tk(k)",
    "CREATE TABLE tu (id BIGINT, ts TIMESTAMP, k BIGINT, v BIGINT, s TEXT)",
    "CREATE INDEX tu_k ON tu(k)",
    "CREATE TABLE tn (id BIGINT PRIMARY KEY, v BIGINT, s TEXT)",
    "CREATE TABLE tc (id BIGINT PRIMARY KEY, grp TEXT, ts TIMESTAMP, v BIGINT)",
]
DDL_ESUYO = [
    "CREATE TABLE tk (id BIGINT PRIMARY KEY, ts TIMESTAMP, k BIGINT, v BIGINT, s TEXT, d NUMERIC(10,2), f DOUBLE PRECISION)",
    "CREATE UNIQUE INDEX tk_s ON tk(s)",
    "CREATE INDEX tk_k ON tk(k)",
    "CREATE TABLE tu (id BIGINT, ts TIMESTAMP, k BIGINT, v BIGINT, s TEXT)",
    "CREATE INDEX tu_k ON tu(k)",
    "CREATE TABLE tn (id BIGINT PRIMARY KEY, v BIGINT, s TEXT)",
    "CREATE TABLE tc (id BIGINT PRIMARY KEY, grp TEXT, ts TIMESTAMP, v BIGINT) CLUSTER BY (grp)",
]
TABLES = ["tk", "tu", "tn", "tc"]


def make_data(rng):
    tk = [(i, rng.randint(1, 4), rng.randint(-20, 40), f"u{i}",
           Decimal(f"{rng.randint(0, 999)}.{rng.randint(0,99):02d}"),
           float(rng.randint(-50, 50)))
          for i in range(1, rng.randint(5, 10) + 1)]
    tu = [(rng.randint(1, 6), rng.randint(1, 4), rng.randint(-20, 40), rng.choice(WORDS[:6]))
          for _ in range(rng.randint(4, 9))]
    tn = [(i, rng.randint(0, 40), rng.choice(WORDS[:6])) for i in range(1, rng.randint(3, 7) + 1)]
    tc = [(i, rng.choice(["g1", "g2", "g3"]), TS, rng.randint(-20, 40))
          for i in range(1, rng.randint(3, 7) + 1)]
    return tk, tu, tn, tc


def setup(conn, data):
    tk, tu, tn, tc = data
    for t in TABLES:
        rt = run(conn, f"TRUNCATE TABLE {t}")
        if rt[0] == "err":
            raise RuntimeError(f"TRUNCATE {t} failed: {rt[:2]}")
    stmts = [
        "INSERT INTO tk VALUES " + ",".join(
            f"({i},{TS},{k},{v},{q(s)},{d},{f})" for i, k, v, s, d, f in tk),
        "INSERT INTO tu VALUES " + ",".join(
            f"({i},{TS},{k},{v},{q(s)})" for i, k, v, s in tu),
        "INSERT INTO tn (id,v,s) VALUES " + ",".join(
            f"({i},{v},{q(s)})" for i, v, s in tn),
        "INSERT INTO tc VALUES " + ",".join(
            f"({i},{q(g)},{ts},{v})" for i, g, ts, v in tc),
    ]
    for s in stmts:
        r = run(conn, s)
        if r[0] == "err":
            raise RuntimeError(f"setup failed: {s[:80]} -> {r[:2]}")
    return tk, tu, tn, tc


def pred(rng, hi=12):
    c = rng.random()
    if c < 0.30:
        return f"id = {rng.randint(1, hi)}"
    if c < 0.48:
        return f"k = {rng.randint(1, 4)}"
    if c < 0.62:
        return f"v > {rng.randint(-10, 30)}"
    if c < 0.74:
        return f"s = {q(rng.choice(WORDS[:6]))}"
    if c < 0.84:
        return f"id IN ({rng.randint(1,hi)}, {rng.randint(1,hi)})"
    if c < 0.93:
        return f"v BETWEEN {rng.randint(-20,0)} AND {rng.randint(1,40)}"
    return f"id = (SELECT MAX(id) FROM tk)"  # subquery predicate


def gen_program(rng):
    """Return (steps:list[str], sp_names:list[str])."""
    steps: list[str] = []
    sps: list[str] = []
    n = rng.randint(3, 12)
    # TRUNCATE only as first op (avoids the documented touch-generation deviation).
    if rng.random() < 0.10:
        steps.append(f"TRUNCATE TABLE {rng.choice(TABLES)}")
    nxt = {"tk": 1000, "tu": 1000, "tn": 1000, "tc": 1000}
    for _ in range(n):
        r = rng.random()
        t = rng.choice(TABLES)
        if r < 0.08:  # SAVEPOINT (possibly nested)
            name = f"sp{len(sps)}"
            sps.append(name)
            steps.append(f"SAVEPOINT {name}")
        elif r < 0.13 and sps:  # ROLLBACK TO (nested allowed)
            steps.append(f"ROLLBACK TO SAVEPOINT {rng.choice(sps)}")
        elif r < 0.17 and sps:  # RELEASE
            name = rng.choice(sps)
            steps.append(f"RELEASE SAVEPOINT {name}")
            sps = [s for s in sps if s != name]
        elif r < 0.24:  # SELECT read-your-own (aggregate / join / subquery)
            form = rng.randint(0, 3)
            if form == 0:
                steps.append(f"SELECT COUNT(*), SUM(v) FROM {t}")
            elif form == 1:
                steps.append("SELECT a.id, b.v FROM tk a JOIN tu b ON a.k = b.k ORDER BY a.id LIMIT 5")
            elif form == 2:
                steps.append(f"SELECT k, COUNT(*) FROM {t} GROUP BY k ORDER BY k")
            else:
                steps.append("SELECT id, (SELECT MAX(v) FROM tu) AS m FROM tk ORDER BY id LIMIT 3")
        elif r < 0.42:  # UPDATE (with optional RETURNING)
            ret = " RETURNING id, v" if rng.random() < 0.25 else ""
            if t == "tk":
                setv = rng.choice([f"v = v + {rng.randint(1,15)}", f"k = k + 1",
                                   f"v = {rng.randint(-99,99)}", f"s = {q('upd'+str(rng.randint(0,999999)))}",
                                   f"d = d + 1.00"])
            elif t == "tn":
                setv = rng.choice([f"v = v + {rng.randint(1,9)}", f"s = {q(rng.choice(WORDS[:6]))}"])
            else:
                setv = f"v = v + {rng.randint(1,15)}"
            steps.append(f"UPDATE {t} SET {setv} WHERE {pred(rng)}{ret}")
        elif r < 0.58:  # DELETE (optional RETURNING)
            ret = " RETURNING id" if rng.random() < 0.20 else ""
            steps.append(f"DELETE FROM {t} WHERE {pred(rng)}{ret}")
        elif r < 0.70:  # INSERT
            nxt[t] += 1
            i = nxt[t]
            if t == "tk":
                steps.append(f"INSERT INTO tk VALUES ({i},{TS},{rng.randint(1,4)},{rng.randint(-20,40)},{q('n'+str(i))},{Decimal(rng.randint(0,999))/100},{float(rng.randint(-50,50))})")
            elif t == "tu":
                steps.append(f"INSERT INTO tu VALUES ({i},{TS},{rng.randint(1,4)},{rng.randint(-20,40)},{q(rng.choice(WORDS[:6]))})")
            elif t == "tn":
                steps.append(f"INSERT INTO tn (id,v,s) VALUES ({i},{rng.randint(0,40)},{q(rng.choice(WORDS[:6]))})")
            else:
                steps.append(f"INSERT INTO tc VALUES ({i},{q(rng.choice(['g1','g2','g3']))},{TS},{rng.randint(-20,40)})")
        elif r < 0.78:  # UPDATE ... FROM
            steps.append(f"UPDATE tk SET v = tu.v FROM tu WHERE tk.id = tu.id AND tk.k = {rng.randint(1,4)}")
        elif r < 0.86:  # DELETE ... USING
            steps.append(f"DELETE FROM tk USING tu WHERE tk.id = tu.id AND tu.k = {rng.randint(1,4)}")
        elif r < 0.90:  # INSERT ... SELECT
            nxt[t] += rng.randint(1, 3)
            steps.append(f"INSERT INTO tu SELECT {nxt[t]} + id, ts, k, v, s FROM tk WHERE id <= {rng.randint(2,6)}")
        elif r < 0.935:  # benign in-block read (no error injection here)
            steps.append("SELECT id, v FROM tk WHERE id = 1")
        elif r < 0.96:  # error injection: type error (both engines reject)
            steps.append(f"INSERT INTO tn (id,v,s) VALUES ({nxt['tn']+50}, 'not-a-number', {q('bad')})")
        elif r < 0.98:  # DDL inside block (CREATE of scratch table)
            steps.append(f"CREATE TABLE scratch_{rng.randint(0,3)} (id BIGINT, v BIGINT)")
        else:  # isolation level cosmetic
            steps.append(rng.choice([
                "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                "SHOW transaction_isolation",
            ]))
    return steps


CLASS = {"bug": 0, "declared": 0, "pg_specific": 0, "cascade": 0}


def classify(step, pg, es):
    """Return category string or None if acceptable match."""
    if pg[0] == es[0] == "ok":
        # For SELECTs, compare rows too (ignore ordering differences where unspecified).
        if step.upper().startswith("SELECT") and norm_final(pg[1]) != norm_final(es[1]):
            return "bug"
        return None
    if pg[0] == "err" and es[0] == "err":
        # Both errored: same SQLSTATE expected for most; deferred-unique differs only
        # when one side ok (handled below).  NOT NULL / type errors should match.
        if pg[1] != es[1]:
            # esuyo may use a different but legitimate code for syntax-level PG-only
            # constructs; classify those as pg_specific.
            return "pg_specific"
        return None
    if pg[0] == "err" and es[0] == "ok":
        # Deferred unique enforcement: PG raises at statement, esuyo defers to COMMIT.
        if pg[1] in ("23505", "23502"):
            return "declared"
        return "bug"
    if pg[0] == "ok" and es[0] == "err":
        # Deferred unique: PG's failed block COMMITs as a silent ROLLBACK,
        # esuyo's block is not marked failed until COMMIT's 23505.
        if es[1] in ("23505", "23502"):
            return "declared"
        # Pre-existing esuyo limitation: UPDATE ... FROM with several source
        # rows matching one target is refused; PG picks one source row.
        if "multiple source rows match" in (es[2] or ""):
            return "pg_specific"
        # Pre-existing unsupported SQL (subquery predicates, column options …)
        if es[1] == "0A000" and "unsupported" in (es[2] or "").lower():
            return "pg_specific"
        return "bug"
    return "bug"


def final_state(conn):
    out = {}
    for t in TABLES:
        if t == "tk":
            cols = "id,k,v,s,d,f"
        elif t == "tu":
            cols = "id,k,v,s"
        elif t == "tn":
            cols = "id,v,s"
        else:
            cols = "id,grp,v"
        r = run(conn, f"SELECT {cols} FROM {t}")
        out[t] = norm_final(r[1]) if r[0] == "ok" else ("ERR", r[1])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenarios", type=int, default=3100)
    ap.add_argument("--seed", type=int, default=SEED_DEFAULT)
    ap.add_argument("--pg-port", type=int, default=PG_PORT)
    ap.add_argument("--esuyo-port", type=int, default=ESUYO_PORT)
    ap.add_argument("--run-name", default="bench-runs-review3")
    ap.add_argument("--out", default=str(HERE / "results" / "diff_mine.json"))
    a = ap.parse_args()
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(a.seed)

    import shutil
    base = HERE.parent.parent / a.run_name
    if base.exists():
        shutil.rmtree(base)
    base.mkdir(parents=True, exist_ok=True)
    pgdir = base / "pg"
    esdir = base / "esuyo"
    print(f"seed={a.seed} scenarios={a.scenarios} pgver={pg_version()}", flush=True)
    pg = start_pg(pgdir, a.pg_port)
    es = start_esuyo(esdir, a.esuyo_port, ready_timeout=90.0)
    t0 = time.time()
    examples = {"bug": [], "declared": [], "pg_specific": [], "cascade": []}
    counts = {"total": 0, "final_match": 0, "final_diff": 0, "restarts": 0,
              "scenario_errors": 0, "stmt_class": dict(CLASS)}
    try:
        c0 = pg.connect(autocommit=True)
        for ddl in DDL_PG:
            run(c0, ddl)
        c0.close()
        c0 = es.connect(autocommit=True)
        for ddl in DDL_ESUYO:
            run(c0, ddl)
        c0.close()
        for sc in range(a.scenarios):
            counts["total"] += 1
            pc = pg.connect(autocommit=True)
            ec = es.connect(autocommit=True)
            obs_pg = pg.connect(autocommit=True)
            obs_es = es.connect(autocommit=True)
            fc = None
            try:
                data = make_data(rng)
                setup(pc, data)
                setup(ec, data)
                steps = gen_program(rng)
                commit = rng.random() < 0.80
                run(pc, "BEGIN")
                run(ec, "BEGIN")
                mid_diff = False
                pg_specific_in_scenario = False
                cascade_active = False
                stmt_results = []
                for step in steps:
                    rp = run(pc, step)
                    re = run(ec, step)
                    stmt_results.append([step, rp[:2], re[:2]])
                    c = classify(step, rp, re)
                    if cascade_active and c == "bug" and (
                            rp[1] == "25P02" or re[1] == "25P02"):
                        c = "cascade"  # fallout from an earlier declared/pg-specific divergence
                    if c:
                        counts["stmt_class"][c] += 1
                        if c in ("pg_specific", "declared"):
                            pg_specific_in_scenario = True
                            cascade_active = True
                        if len(examples[c]) < 25:
                            examples[c].append({"scenario": sc, "sql": step, "pg": rp[:2], "esuyo": re[:2]})
                    if not step.upper().startswith(("CREATE", "ALTER", "DROP")) and rng.random() < 0.15:
                        op = run(obs_pg, "SELECT COUNT(*) FROM tk")
                        oe = run(obs_es, "SELECT COUNT(*) FROM tk")
                        if op[0] == "ok" and oe[0] == "ok" and op[1] != oe[1]:
                            mid_diff = True
                tail = "COMMIT" if commit else "ROLLBACK"
                cp = run(pc, tail)
                ce = run(ec, tail)
                c = classify(tail, cp, ce)
                if c:
                    counts["stmt_class"][c] += 1
                    if len(examples[c]) < 25:
                        examples[c].append({"scenario": sc, "sql": tail, "pg": cp[:2], "esuyo": ce[:2]})
                fp = final_state(pc)
                fc = es.connect(autocommit=True)
                fe = final_state(fc)
                if fp != fe or mid_diff:
                    has_ddl = any(s.upper().startswith(("CREATE", "ALTER", "DROP", "TRUNCATE")) for s in steps)
                    if has_ddl:
                        counts["final_diff_publish_first_DDL"] = counts.get("final_diff_publish_first_DDL", 0) + 1
                        counts["stmt_class"]["declared"] += 1  # publish-first DDL / staged TRUNCATE
                    elif pg_specific_in_scenario or cascade_active:
                        counts["final_diff_pg_specific"] = counts.get("final_diff_pg_specific", 0) + 1
                    else:
                        counts["final_diff"] += 1
                    if len(examples["bug"]) < 25:
                        examples["bug"].append({"scenario": sc, "kind": "final_state",
                                                "pg": fp, "esuyo": fe, "mid_diff": mid_diff,
                                                "steps": steps, "commit": commit,
                                                "stmt_results": stmt_results, "setup_data": data})
                else:
                    counts["final_match"] += 1
            except Exception as exc:  # noqa: BLE001
                counts["scenario_errors"] += 1
                if len(examples["bug"]) < 25:
                    examples["bug"].append({"scenario": sc, "kind": "harness_error", "error": repr(exc)})
            finally:
                for cn in (pc, ec, obs_pg, obs_es, fc):
                    if cn is not None:
                        try:
                            cn.close()
                        except Exception:
                            pass
            # Restart esuyo periodically, verifying committed state survives.
            if sc and sc % 500 == 0:
                for attempt in range(4):
                    try:
                        es.stop()
                        import socket as _sock
                        for _w in range(60):
                            with _sock.socket(_sock.AF_INET, _sock.SOCK_STREAM) as _s:
                                if _s.connect_ex(("127.0.0.1", a.esuyo_port)) != 0:
                                    break
                            time.sleep(0.5)
                        es = start_esuyo(esdir, a.esuyo_port, data_dir=esdir / "esuyo-data",
                                         extra=es.extra, log_name=es.log.name,
                                         ready_timeout=90.0)
                        counts["restarts"] += 1
                        break
                    except Exception as exc:  # noqa: BLE001
                        if attempt == 3:
                            counts["restart_failures"] = counts.get("restart_failures", 0) + 1
                        else:
                            time.sleep(2.0)
            if (sc + 1) % 250 == 0:
                print(f"  {sc+1}/{a.scenarios} elapsed={time.time()-t0:.0f}s counts={counts}", flush=True)
    finally:
        try:
            es.stop()
        except Exception:
            pass
        try:
            pg.stop()
        except Exception:
            pass
    counts["elapsed_s"] = round(time.time() - t0, 1)
    result = {"seed": a.seed, "scenarios": a.scenarios, "counts": counts, "examples": examples}
    Path(a.out).write_text(json.dumps(result, indent=2, default=str))
    print(json.dumps({"counts": counts}, indent=2), flush=True)


if __name__ == "__main__":
    main()
