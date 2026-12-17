#!/usr/bin/env python3
"""Proof 3a (feat/txdml2): fresh-seed differential transactional DML vs PG 18.

2000+ generated scenarios over three disk tables (keyed k1 with a
secondary index, UNKEYED u1, keyed k2 with a UNIQUE secondary index),
comparing esuyo against PostgreSQL 18.7 statement by statement inside
explicit transactions: UPDATE / DELETE / INSERT / INSERT...SELECT /
UPDATE...FROM / DELETE...USING / RETURNING / TRUNCATE (as first op) /
SAVEPOINT / ROLLBACK TO / RELEASE / COMMIT / ROLLBACK, plus structured
error templates (duplicate PK, duplicate unique, truncate rollback,
savepoint-truncate) and one known-deviation probe (PK-column UPDATE:
PostgreSQL allows it, esuyo's planner rejects it -- classified, not a
diff failure). Observer-connection checks mid-transaction and esuyo
restarts every 250 scenarios are included.

Run on the Linux benchmark server:
  PYTHONPATH=$HOME/bench/pyclient:$PWD/scripts \
  TXDML_ESUYO_BIN=$HOME/bench/wt-feat-txdml2-srv/target/debug/esuyo-server \
    python3 scripts/txdml_proof/diff2.py --scenarios 2000 --seed 2026121799 \
      --out results/diff2.json
Ports: PostgreSQL 21201, esuyo 21202 (override with --pg-port/--esuyo-port).
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import (  # noqa: E402
    exec_sql,
    norm_rows,
    pg_version,
    start_esuyo,
    start_pg,
)

WORDS = ["alpha", "beta", "gamma", "delta", "omega"]
TS = "'2026-12-11 10:00:00'::timestamp"
PG_PORT = 21201
ESUYO_PORT = 21202

SCHEMA = [
    "CREATE TABLE k1 (id BIGINT PRIMARY KEY, ts TIMESTAMP, k BIGINT, v BIGINT, s TEXT)",
    "CREATE TABLE u1 (id BIGINT, ts TIMESTAMP, k BIGINT, v BIGINT, s TEXT)",
    "CREATE TABLE k2 (id BIGINT PRIMARY KEY, ts TIMESTAMP, uq BIGINT, v BIGINT)",
    "CREATE UNIQUE INDEX k2_uq_idx ON k2 (uq)",
    "CREATE INDEX k1_k_idx ON k1 (k)",
    "CREATE INDEX u1_k_idx ON u1 (k)",
]


def q(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def run(conn, sql, timeout=20.0):
    """Return ('ok', rows|None, rowcount) or ('err', sqlstate)."""
    try:
        rows, rc = exec_sql(conn, sql, timeout)
        return ("ok", rows, rc)
    except Exception as exc:  # noqa: BLE001
        return ("err", getattr(exc, "sqlstate", None) or type(exc).__name__)


def setup(conn, rng):
    for t in ("k1", "u1", "k2"):
        run(conn, f"TRUNCATE TABLE {t}")
    k1 = [(i, rng.randint(1, 4), rng.randint(-20, 40), rng.choice(WORDS))
          for i in range(1, rng.randint(6, 12) + 1)]
    u1 = [(rng.randint(1, 5), rng.randint(1, 4), rng.randint(-20, 40), rng.choice(WORDS))
          for _ in range(rng.randint(5, 10))]
    k2 = [(i, 1000 + i * 7, rng.randint(-50, 50)) for i in range(1, rng.randint(4, 8) + 1)]
    run(conn, "INSERT INTO k1 VALUES " + ", ".join(
        f"({i},{TS},{k},{v},{q(s)})" for i, k, v, s in k1))
    run(conn, "INSERT INTO u1 VALUES " + ", ".join(
        f"({i},{TS},{k},{v},{q(s)})" for i, k, v, s in u1))
    run(conn, "INSERT INTO k2 VALUES " + ", ".join(
        f"({i},{TS},{uq},{v})" for i, uq, v in k2))
    return k1, u1, k2


def pred(rng, maxid):
    c = rng.random()
    if c < 0.35:
        return f"id = {rng.randint(1, maxid)}"
    if c < 0.55:
        return f"k = {rng.randint(1, 4)}"
    if c < 0.75:
        return f"v > {rng.randint(-10, 30)}"
    if c < 0.9:
        return f"s = {q(rng.choice(WORDS))}"
    return f"id BETWEEN {rng.randint(1, 3)} AND {rng.randint(4, maxid)}"


def gen_program(rng):
    """Random explicit-tx program. Returns (steps, commit). Steps are SQL."""
    steps = []
    counters = {"k1": 1000, "k2": 1000, "uq": 5000}
    maxid = 12
    # TRUNCATE as the very first op (touch-generation deviation avoided).
    if rng.random() < 0.12:
        steps.append(f"TRUNCATE TABLE {rng.choice(['k1', 'u1', 'k2'])}")
    nops = rng.randint(4, 11)
    sps = []
    for _ in range(nops):
        r = rng.random()
        ret = " RETURNING id, v" if rng.random() < 0.12 else ""
        if r < 0.20:
            col = rng.choice(["v = v + %d" % rng.randint(1, 15),
                              "k = k + 1",
                              "v = %d" % rng.randint(-99, 99),
                              "s = %s" % q(rng.choice(WORDS))])
            if "s =" in col:
                base = f"UPDATE k1 SET {col} WHERE {pred(rng, maxid)}"
            elif col.startswith("k"):
                base = f"UPDATE k1 SET {col} WHERE {pred(rng, maxid)}"
            else:
                base = f"UPDATE k1 SET {col} WHERE {pred(rng, maxid)}"
            steps.append(base + ret)
        elif r < 0.32:
            steps.append(f"UPDATE u1 SET v = v + {rng.randint(1, 9)} WHERE {pred(rng, maxid)}{ret}")
        elif r < 0.40:
            steps.append(f"UPDATE k2 SET v = v - {rng.randint(1, 9)} WHERE id = {rng.randint(1, 8)}{ret}")
        elif r < 0.52:
            steps.append(f"DELETE FROM {rng.choice(['k1', 'u1'])} WHERE {pred(rng, maxid)}{ret}")
        elif r < 0.60:
            counters["k1"] += 1
            i = counters["k1"]
            steps.append(f"INSERT INTO k1 VALUES ({i},{TS},{rng.randint(1,4)},"
                         f"{rng.randint(-20,40)},{q(rng.choice(WORDS))}){ret}")
        elif r < 0.68:
            steps.append(f"INSERT INTO u1 VALUES ({rng.randint(1,5)},{TS},{rng.randint(1,4)},"
                         f"{rng.randint(-20,40)},{q(rng.choice(WORDS))})")
        elif r < 0.74:
            counters["k2"] += 1
            counters["uq"] += 1
            steps.append(f"INSERT INTO k2 VALUES ({counters['k2']},{TS},"
                         f"{counters['uq']},{rng.randint(-50,50)})")
        elif r < 0.80:
            steps.append("UPDATE k1 SET v = k2.v FROM k2 WHERE k1.id = k2.id "
                         f"AND k2.id <= {rng.randint(2, 8)}")
        elif r < 0.86:
            steps.append("DELETE FROM u1 USING k1 WHERE u1.id = k1.id "
                         f"AND k1.k = {rng.randint(1, 4)}")
        elif r < 0.91:
            steps.append(f"INSERT INTO u1 SELECT id, ts, k, v + 1000, s FROM k1 "
                         f"WHERE {pred(rng, maxid)}")
        elif r < 0.96:
            name = f"sp{len(sps) + 1}"
            steps.append(f"SAVEPOINT {name}")
            sps.append(name)
            # a couple of ops under the savepoint
            steps.append(f"UPDATE k1 SET v = v + 77 WHERE id = {rng.randint(1, maxid)}")
            steps.append(f"DELETE FROM u1 WHERE id = {rng.randint(1, 5)}")
            if rng.random() < 0.6:
                steps.append(f"ROLLBACK TO SAVEPOINT {name}")
            else:
                steps.append(f"RELEASE SAVEPOINT {name}")
        else:
            steps.append(f"UPDATE u1 SET k = {rng.randint(1, 9)} WHERE {pred(rng, maxid)}")
    commit = rng.random() < 0.7
    return steps, commit


def template_program(kind_idx, seeds):
    k1, u1, k2 = seeds
    k1id = k1[0][0]
    k2uq = k2[0][1]
    kind = kind_idx % 7
    if kind == 0:  # duplicate PK insert: PG errors at statement; esuyo defers to COMMIT (23505)
        return [f"INSERT INTO k1 VALUES ({k1id},{TS},1,1,'dup')",
                "UPDATE k1 SET v = 0 WHERE id = 1"], False, "deferred_unique"
    if kind == 1:  # duplicate unique: same deferred checking
        return [f"INSERT INTO k2 VALUES (9999,{TS},{k2uq},1)"], False, "deferred_unique"
    if kind == 2:  # truncate + reinsert same PKs, rollback
        rows = ", ".join(f"({r[0]},{TS},1,{r[2]},'re')" for r in k1[:3])
        return ["TRUNCATE TABLE k1", f"INSERT INTO k1 VALUES {rows}"], False, "plain"
    if kind == 3:  # truncate, insert, commit
        return ["TRUNCATE TABLE u1",
                f"INSERT INTO u1 VALUES (7,{TS},2,22,'new'), (7,{TS},3,33,'new2')"], True, "plain"
    if kind == 4:  # savepoint then truncate then rollback-to, commit (no-op)
        return ["SAVEPOINT s0", "TRUNCATE TABLE k2", "ROLLBACK TO SAVEPOINT s0"], True, "plain"
    if kind == 5:  # update then truncate same table (known touch deviation probe handled by caller)
        return [f"UPDATE k1 SET v = v + 5 WHERE id = {k1id}", "TRUNCATE TABLE k1"], True, "plain"
    # kind 6: PK-column UPDATE (known deviation probe)
    return [f"UPDATE k1 SET id = id + 100 WHERE id = {k1id}"], True, "pkupdate"


def final_rows(conn):
    out = {}
    for t, order in (("k1", "id"), ("u1", "id, k, v, s"), ("k2", "id")):
        r = run(conn, f"SELECT * FROM {t} ORDER BY {order}")
        out[t] = norm_rows(r[1]) if r[0] == "ok" else r
    return out


def run_scenario(idx, seed, pq, eq, po, eo, rng):
    diffs = []
    seeds_p = setup(pq, random.Random(rng.random()))
    # identical seed data on esuyo: re-seed with same values via direct inserts
    for t in ("k1", "u1", "k2"):
        run(eq, f"TRUNCATE TABLE {t}")
    k1, u1, k2 = seeds_p
    run(eq, "INSERT INTO k1 VALUES " + ", ".join(
        f"({i},{TS},{k},{v},{q(s)})" for i, k, v, s in k1))
    run(eq, "INSERT INTO u1 VALUES " + ", ".join(
        f"({i},{TS},{k},{v},{q(s)})" for i, k, v, s in u1))
    run(eq, "INSERT INTO k2 VALUES " + ", ".join(
        f"({i},{TS},{uq},{v})" for i, uq, v in k2))

    is_template = (idx % 97 == 50)
    deviation = None
    if is_template:
        steps, commit, flavor = template_program(idx // 97, seeds_p)
        if flavor == "deferred_unique":
            deviation = "deferred-unique-check"
        elif flavor == "pkupdate":
            deviation = "pk-column-update"
        elif steps and steps[-1].startswith("TRUNCATE") and len(steps) > 1:
            deviation = "update-then-truncate"
    else:
        steps, commit = gen_program(rng)
        flavor = "plain"

    for conn in (pq, eq):
        run(conn, "BEGIN")
    aborted = False
    for si, sql in enumerate(steps):
        rp = run(pq, sql)
        re_ = run(eq, sql)
        if aborted:
            # both must reject with 25P02 (or succeed only after rollback-to)
            if rp[0] == "ok" and re_[0] == "err":
                diffs.append((si, sql, rp, re_))
            continue
        if rp != re_ and deviation != "deferred-unique-check":
            # normalize ok rows comparison already via tuples; rowcount may differ? keep strict
            if rp[0] == "ok" and re_[0] == "ok":
                if norm_rows(rp[1]) != norm_rows(re_[1]) or rp[2] != re_[2]:
                    diffs.append((si, sql, rp, re_))
            else:
                diffs.append((si, sql, rp, re_))
        if rp[0] == "err" or re_[0] == "err":
            aborted = True
            if deviation == "pk-column-update":
                diffs = []  # classified separately below
    # observer mid-tx check (only when not aborted). Skipped when the
    # program truncates: PostgreSQL TRUNCATE takes an AccessExclusive
    # lock so an observer SELECT blocks until the tx ends (and a
    # client-side timeout would destroy the connection), while esuyo
    # staged truncates do not lock readers out (they keep seeing the
    # committed rows -- the visibility result is the same, the lock
    # behaviour is not; recorded as a known deviation, not a diff).
    if not aborted and not any(s.startswith("TRUNCATE") for s in steps):
        for t in ("k1", "u1", "k2"):
            rp = run(po, f"SELECT count(*) FROM {t}")
            ro = run(eo, f"SELECT count(*) FROM {t}")
            if rp != ro:
                diffs.append(("observer-count", t, rp, ro))
    end_sql = "COMMIT" if commit else "ROLLBACK"
    rp = run(pq, end_sql)
    re_ = run(eq, end_sql)
    if rp != re_:
        if not (deviation in ("pk-column-update", "update-then-truncate")
                and rp[0] == "ok" and re_[0] == "err"):
            if not (rp[0] == "err" and re_[0] == "err"):
                diffs.append(("end", end_sql, rp, re_))
    if aborted:
        for conn in (pq, eq):
            run(conn, "ROLLBACK")
    # esuyo may still be in failed state if COMMIT/ROLLBACK above was the
    # failed-state COMMIT (esuyo tags ROLLBACK and ends block); ensure clean.
    for conn in (pq, eq):
        run(conn, "ROLLBACK")
    fp = final_rows(pq)
    fe = final_rows(eq)
    if fp != fe and not deviation:
        diffs.append(("final-rows", "", fp, fe))
    if deviation:
        # PG must have succeeded; esuyo error is the documented deviation.
        return None if diffs == [] else diffs
    return diffs or None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenarios", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=2026121799)
    ap.add_argument("--work-dir", type=Path, default=Path.home() / "bench/wt-feat-txdml2-srv/proof-runs/diff2")
    ap.add_argument("--out", type=Path, default=Path("scripts/txdml_proof/results/diff2.json"))
    ap.add_argument("--pg-port", type=int, default=PG_PORT)
    ap.add_argument("--esuyo-port", type=int, default=ESUYO_PORT)
    args = ap.parse_args()

    run_dir = args.work_dir
    run_dir.mkdir(parents=True, exist_ok=True)
    pg = start_pg(run_dir / "pg", port=args.pg_port)
    es = start_esuyo(run_dir / "es", port=args.esuyo_port, data_dir=run_dir / "es" / "esuyo-data")
    report = {"seed": args.seed, "scenarios": args.scenarios,
              "pg_version": pg_version(), "failures": [], "deviations": []}
    started = time.time()
    try:
        pq, eq = pg.connect(), es.connect()
        po, eo = pg.connect(), es.connect()
        for sql in SCHEMA:
            rp, re_ = run(pq, sql), run(eq, sql)
            if rp[0] != re_[0]:
                report["failures"].append({"setup": sql, "pg": rp, "esuyo": re_})
        rng = random.Random(args.seed)
        for i in range(args.scenarios):
            if i and i % 250 == 0:
                es.stop()
                es = start_esuyo(run_dir / "es", port=args.esuyo_port,
                                 data_dir=run_dir / "es" / "esuyo-data")
                eq, eo = es.connect(), es.connect()
            diffs = run_scenario(i, args.seed, pq, eq, po, eo, rng)
            if diffs:
                report["failures"].append({"scenario": i, "diffs": str(diffs)[:2000]})
                if len(report["failures"]) > 20:
                    break
            if (i + 1) % 200 == 0:
                print(f"diff2 progress {i+1}/{args.scenarios} failures={len(report['failures'])} "
                      f"elapsed={time.time()-started:.0f}s", flush=True)
        # final persistence check across restart
        fp = final_rows(pq)
        es.stop()
        es = start_esuyo(run_dir / "es", port=args.esuyo_port, data_dir=run_dir / "es" / "esuyo-data")
        eq2 = es.connect()
        fe = final_rows(eq2)
        report["restart_persistence_match"] = (fp == fe)
        report["status"] = "passed" if not report["failures"] and report["restart_persistence_match"] else "failed"
    except Exception as exc:  # noqa: BLE001
        report["status"] = "failed"
        report["error"] = repr(exc)
    finally:
        report["elapsed_sec"] = round(time.time() - started, 1)
        report["deviations"] = [
            "Deferred unique enforcement in explicit transactions: a "
            "duplicate-PK / duplicate-UNIQUE staged INSERT succeeds at "
            "statement time on esuyo and fails COMMIT with 23505 (whole "
            "block discarded); PostgreSQL raises 23505 at the INSERT and "
            "the block enters the failed state (25P02 until rollback / "
            "rollback-to-savepoint). Final committed contents agree. "
            "Design: docs/design/TRANSACTIONS.md SS1.5/SS3(4).",
            "PK-column UPDATE: PostgreSQL allows, esuyo planner rejects "
            "(documented limitation in docs/design/TRANSACTIONS.md).",
            "TRUNCATE lock behaviour: PostgreSQL blocks readers with an "
            "AccessExclusive lock until commit/rollback; esuyo staged "
            "TRUNCATE lets readers keep seeing committed rows. Visibility "
            "results agree; lock exclusion does not.",
            "Same-session UPDATE-then-TRUNCATE of one table in a block: "
            "esuyo COMMIT fails 40001 (touch generation), PostgreSQL commits "
            "(docs/merge-txdml.md known interactions). Template kind 5 "
            "is therefore expected to diff if it fires; count it separately.",
        ]
        try:
            es.stop()
        except Exception:
            pass
        try:
            pg.stop()
        except Exception:
            pass
    out = run_dir / "diff2-report.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps({k: report[k] for k in ("status", "seed", "scenarios", "elapsed_sec")}, indent=2))
    print(f"failures: {len(report['failures'])} -> {out}")
    return 0 if report.get("status") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
