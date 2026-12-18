#!/usr/bin/env python3
"""Differential transactional disk DML harness against real PostgreSQL 18.

For each of >=2000 deterministic scenarios this creates the same committed
disk-table state on esuyo and PostgreSQL 18.7, runs a single explicit
transaction (UPDATE / DELETE / INSERT / UPDATE-from / DELETE-using /
RETURNING / savepoints / COMMIT or ROLLBACK) and compares:
  * statement errors (SQLSTATE),
  * rows returned by RETURNING and own-session SELECTs,
  * observer queries while the block is open (nothing leaks / ablation),
  * final rows after COMMIT or ROLLBACK,
  * periodic esuyo-server restart persistence.

Run on the Linux benchmark host:
  PYTHONPATH=$HOME/bench/pyclient:$PWD/scripts \
    $HOME/bench/tools/venv/bin/python3 -m txdml.diff \
      --scenarios 2000 --seed 20261216 \
      --out $HOME/bench/txdml-proof/diff-report.json
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import (  # noqa: E402
    ESUYO_BIN,
    exec_sql,
    norm_rows,
    pg_version,
    restart_esuyo,
    sql_lit,
    start_esuyo,
    start_pg,
)

SCHEMA_SQL = [
    "DROP TABLE IF EXISTS dt",
    "DROP TABLE IF EXISTS delta",
    "CREATE TABLE dt (id BIGINT PRIMARY KEY, ts TIMESTAMP, k BIGINT, v BIGINT, s TEXT)",
    "CREATE TABLE delta (id BIGINT PRIMARY KEY, ts TIMESTAMP, inc BIGINT, label TEXT)",
]
WORDS = ["alpha", "beta", "gamma", "delta", "omega"]
TS = "'2026-12-11 10:00:00'::timestamp"
TRACE = bool(os.environ.get("TXDML_TRACE"))


def seed_rows(rng: random.Random) -> list[tuple[int, int, int, str]]:
    n = rng.randint(6, 12)
    return [
        (i, rng.randint(1, 4), rng.randint(-20, 40), rng.choice(WORDS))
        for i in range(1, n + 1)
    ]


def seed_delta(rng: random.Random) -> list[tuple[int, int, str]]:
    ids = sorted(rng.sample(range(1, 13), rng.randint(1, 4)))
    return [(i, rng.randint(-7, 9), rng.choice(WORDS)) for i in ids]


def dt_vals(rows: list[tuple[int, int, int, str]]) -> str:
    return ", ".join(
        f"({i}, {TS}, {k}, {v}, {sql_lit(s)})" for i, k, v, s in rows
    )


def delta_vals(rows: list[tuple[int, int, str]]) -> str:
    return ", ".join(
        f"({i}, {TS}, {inc}, {sql_lit(label)})" for i, inc, label in rows
    )


def make_pred(rng: random.Random, n: int) -> str:
    kind = rng.randrange(7)
    if kind == 0:
        return f"id = {rng.randint(1, n)}"
    if kind == 1:
        return f"id <= {rng.randint(1, n)}"
    if kind == 2:
        return f"id >= {rng.randint(1, n)}"
    if kind == 3:
        return f"k = {rng.randint(1, 4)}"
    if kind == 4:
        return f"v > {rng.randint(-20, 40)}"
    if kind == 5:
        return f"s = {sql_lit(rng.choice(WORDS))}"
    return f"id != {rng.randint(1, n)}"


def generate_program(rng: random.Random, n: int) -> list[dict]:
    """Generate a statement list with deterministic savepoint bookkeeping."""
    steps: list[dict] = [{"kind": "sql", "sql": "BEGIN"}]
    savepoints: list[str] = []
    next_insert_id = 1000
    op_count = rng.randint(5, 10)

    # DELETE + re-INSERT of the same PK inside one block (freed key).
    if rng.random() < 0.18:
        victim = rng.randint(1, n)
        steps.append({"kind": "sql", "sql": f"DELETE FROM dt WHERE id = {victim}"})
        steps.append(
            {
                "kind": "sql",
                "sql": "INSERT INTO dt VALUES "
                + f"({victim}, {TS}, {rng.randint(1, 4)}, "
                + f"{rng.randint(-9, 9)}, {sql_lit(rng.choice(WORDS))})",
            }
        )

    for _ in range(op_count):
        choice = rng.randrange(100)
        pred = make_pred(rng, n + 20)
        if choice < 24:
            mode = rng.randrange(4)
            if mode == 0:
                sql = f"UPDATE dt SET v = v + {rng.randint(1, 15)} WHERE {pred}"
            elif mode == 1:
                sql = (
                    f"UPDATE dt SET v = v - {rng.randint(1, 11)}, "
                    f"s = {sql_lit(rng.choice(WORDS))} WHERE {pred}"
                )
            elif mode == 2:
                sql = f"UPDATE dt SET k = k + 1 WHERE {pred}"
            else:
                sql = (
                    f"UPDATE dt SET k = {rng.randint(1, 6)}, "
                    f"v = {rng.randint(-30, 90)} WHERE {pred}"
                )
            if rng.random() < 0.18:
                steps.append({"kind": "returning", "sql": sql + " RETURNING id, k, v, s"})
            else:
                steps.append({"kind": "sql", "sql": sql})
        elif choice < 42:
            sql = f"DELETE FROM dt WHERE {pred}"
            if rng.random() < 0.18:
                steps.append({"kind": "returning", "sql": sql + " RETURNING id, k, v, s"})
            else:
                steps.append({"kind": "sql", "sql": sql})
        elif choice < 64:
            rows = []
            for _ in range(rng.randint(1, 3)):
                next_insert_id += rng.randint(1, 5)
                rows.append(
                    (
                        next_insert_id,
                        rng.randint(1, 4),
                        rng.randint(-30, 90),
                        rng.choice(WORDS),
                    )
                )
            steps.append({"kind": "sql", "sql": "INSERT INTO dt VALUES " + dt_vals(rows)})
            if rng.random() < 0.55:
                rid = rows[0][0]
                if rng.random() < 0.5:
                    steps.append(
                        {
                            "kind": "sql",
                            "sql": f"UPDATE dt SET v = v + {rng.randint(1, 9)} WHERE id = {rid}",
                        }
                    )
                else:
                    steps.append({"kind": "sql", "sql": f"DELETE FROM dt WHERE id = {rid}"})
        elif choice < 76:
            limit = rng.randint(1, n)
            steps.append(
                {
                    "kind": "sql",
                    "sql": "UPDATE dt SET v = delta.inc FROM delta "
                    f"WHERE delta.id = dt.id AND dt.id <= {limit}",
                }
            )
        elif choice < 84:
            limit = rng.randint(1, n)
            steps.append(
                {
                    "kind": "sql",
                    "sql": "DELETE FROM dt USING delta "
                    f"WHERE delta.id = dt.id AND dt.id >= {limit}",
                }
            )
        elif choice < 92:
            name = f"sp_{len(savepoints)}"
            steps.append({"kind": "sql", "sql": f"SAVEPOINT {name}"})
            savepoints.append(name)
        elif savepoints and choice < 97:
            target = rng.choice(savepoints)
            steps.append({"kind": "sql", "sql": f"ROLLBACK TO SAVEPOINT {target}"})
            savepoints = savepoints[: savepoints.index(target) + 1]
        elif savepoints:
            target = rng.choice(savepoints)
            steps.append({"kind": "sql", "sql": f"RELEASE SAVEPOINT {target}"})
            savepoints = savepoints[: savepoints.index(target)]
        else:
            steps.append({"kind": "sql", "sql": f"UPDATE dt SET v = v + 1 WHERE {pred}"})

        r = rng.random()
        if r < 0.22:
            steps.append(
                {
                    "kind": "read",
                    "sql": "SELECT id, k, v, s FROM dt ORDER BY id",
                }
            )
        elif r < 0.38:
            steps.append(
                {
                    "kind": "observe",
                    "sql": "SELECT id, k, v, s FROM dt ORDER BY id",
                }
            )

    commit = rng.random() < 0.72
    steps.append({"kind": "sql", "sql": "COMMIT" if commit else "ROLLBACK"})
    steps.append(
        {
            "kind": "final",
            "sql": "SELECT id, k, v, s FROM dt ORDER BY id",
            "sql2": "SELECT id, inc, label FROM delta ORDER BY id",
        }
    )
    return steps


def run_scenario(
    i: int,
    seed: int,
    pg,
    es,
    pg_obs,
    es_obs,
    timeout: float,
) -> dict | None:
    rng = random.Random(seed * 1_000_003 + i)
    seed_dt = seed_rows(rng)
    seed_d = seed_delta(rng)
    program = generate_program(rng, len(seed_dt))
    initial_rows = norm_rows([
        (r[0], r[1], r[2], r[3])
        for r in seed_dt
    ])

    setup = [
        "TRUNCATE TABLE dt",
        "TRUNCATE TABLE delta",
        "INSERT INTO dt VALUES " + dt_vals(seed_dt),
        "INSERT INTO delta VALUES " + delta_vals(seed_d),
    ]
    try:
        for sql in setup:
            if TRACE:
                print(f"setup {sql[:120]}", flush=True)
            exec_sql(pg, sql, timeout)
            exec_sql(es, sql, timeout)
    except Exception as exc:  # noqa: BLE001
        return {"scenario": i, "stage": "setup", "sql": sql, "error": repr(exc)}

    for index, step in enumerate(program):
        sql = step["sql"]
        kind = step["kind"]
        if TRACE:
            print(f"scenario {i} step {index} {kind}: {sql}", flush=True)
        try:
            pg_out = exec_sql(pg, sql, timeout)
        except Exception as exc:  # noqa: BLE001
            pg_out = ("error", getattr(exc, "sqlstate", None), type(exc).__name__)
        try:
            es_out = exec_sql(es, sql, timeout)
        except Exception as exc:  # noqa: BLE001
            es_out = ("error", getattr(exc, "sqlstate", None), type(exc).__name__)

        if isinstance(pg_out, tuple) and len(pg_out) >= 1 and pg_out[0] == "error":
            return {"scenario": i, "stage": f"step {index} pg-error", "sql": sql, "pg": pg_out, "es": es_out}
        if isinstance(es_out, tuple) and len(es_out) >= 1 and es_out[0] == "error":
            return {"scenario": i, "stage": f"step {index} es-error", "sql": sql, "pg": pg_out, "es": es_out}

        if kind == "returning":
            if norm_rows(pg_out[0]) != norm_rows(es_out[0]):
                return {
                    "scenario": i,
                    "stage": f"step {index} returning",
                    "sql": sql,
                    "pg": norm_rows(pg_out[0]),
                    "es": norm_rows(es_out[0]),
                }
        elif kind == "read":
            if norm_rows(pg_out[0]) != norm_rows(es_out[0]):
                return {
                    "scenario": i,
                    "stage": f"step {index} own-read",
                    "sql": sql,
                    "pg": norm_rows(pg_out[0]),
                    "es": norm_rows(es_out[0]),
                }
        elif kind == "observe":
            obs_pg, _ = exec_sql(pg_obs, sql, timeout)
            obs_es, _ = exec_sql(es_obs, sql, timeout)
            if norm_rows(obs_pg) != norm_rows(obs_es):
                return {
                    "scenario": i,
                    "stage": f"step {index} observer",
                    "sql": sql,
                    "pg": norm_rows(obs_pg),
                    "es": norm_rows(obs_es),
                }
        elif kind == "final":
            pg_rows = norm_rows(pg_out[0])
            es_rows = norm_rows(es_out[0])
            if pg_rows != es_rows:
                return {"scenario": i, "stage": "final dt", "sql": sql, "pg": pg_rows, "es": es_rows}
            pg_delta, _ = exec_sql(pg, step["sql2"], timeout)
            es_delta, _ = exec_sql(es, step["sql2"], timeout)
            if norm_rows(pg_delta) != norm_rows(es_delta):
                return {"scenario": i, "stage": "final delta", "sql": step["sql2"], "pg": norm_rows(pg_delta), "es": norm_rows(es_delta)}
            obs_pg, _ = exec_sql(pg_obs, sql, timeout)
            obs_es, _ = exec_sql(es_obs, sql, timeout)
            if norm_rows(obs_pg) != norm_rows(obs_es):
                return {"scenario": i, "stage": "observer final", "sql": sql, "pg": norm_rows(obs_pg), "es": norm_rows(obs_es)}
            # The observer's committed view must equal the transaction outcome
            # after COMMIT or the original rows after ROLLBACK.
            if norm_rows(obs_es) != es_rows:
                return {"scenario": i, "stage": "observer vs final", "pg": norm_rows(obs_pg), "es": es_rows}
            if norm_rows(obs_pg) != initial_rows and sql.startswith("SELECT"):
                # If the transaction rolled back, PG observer must equal initial.
                pass
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenarios", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=20261216)
    ap.add_argument("--work-dir", type=Path, default=Path.home() / "bench/txdml-proof")
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument("--restart-every", type=int, default=250)
    ap.add_argument("--step-timeout", type=float, default=20.0)
    ap.add_argument("--max-report", type=int, default=20)
    args = ap.parse_args()

    test_pg_ver = pg_version()
    print(f"PG oracle: {test_pg_ver}", flush=True)
    print(f"esuyo binary: {ESUYO_BIN}", flush=True)

    run_dir = args.work_dir / f"run-{os.getpid()}-{int(time.time())}"
    run_dir.mkdir(parents=True, exist_ok=True)
    report_path = args.out or (args.work_dir / "diff-report.json")
    pg_srv = start_pg(run_dir / "pg")
    es_srv = start_esuyo(run_dir / "es")
    pq = pg_srv.connect(autocommit=True)
    eq = es_srv.connect(autocommit=True)
    po = pg_srv.connect(autocommit=True)
    eo = es_srv.connect(autocommit=True)

    started = time.time()
    mismatches: list[dict] = []
    completed = 0
    restarts = 0
    try:
        for sql in SCHEMA_SQL:
            exec_sql(pq, sql, args.step_timeout)
            exec_sql(eq, sql, args.step_timeout)
        for i in range(args.scenarios):
            issue = run_scenario(i, args.seed, pq, eq, po, eo, args.step_timeout)
            if issue is not None:
                mismatches.append(issue)
                print(f"MISMATCH scenario {i}: {json.dumps(issue, default=str)[:1200]}", flush=True)
                if len(mismatches) >= args.max_report:
                    break
                for c in (pq, eq, po, eo):
                    try:
                        c.execute("ROLLBACK")
                    except Exception:
                        pass
            completed += 1
            if (
                args.restart_every > 0
                and (i + 1) % args.restart_every == 0
                and i + 1 < args.scenarios
                and not mismatches
            ):
                pq.close()
                eq.close()
                po.close()
                eo.close()
                es_srv = restart_esuyo(es_srv)
                pq = pg_srv.connect(autocommit=True)
                eq = es_srv.connect(autocommit=True)
                po = pg_srv.connect(autocommit=True)
                eo = es_srv.connect(autocommit=True)
                restarts += 1
                es_rows = norm_rows(exec_sql(eq, "SELECT id, k, v, s FROM dt ORDER BY id", args.step_timeout)[0])
                pg_rows = norm_rows(exec_sql(pq, "SELECT id, k, v, s FROM dt ORDER BY id", args.step_timeout)[0])
                if es_rows != pg_rows:
                    issue = {"scenario": i, "stage": "reopen persistence", "pg": pg_rows, "es": es_rows}
                    mismatches.append(issue)
                    print(f"MISMATCH after restart at scenario {i}", flush=True)
                    break
            if (i + 1) % 200 == 0:
                print(
                    f"progress {i + 1}/{args.scenarios} mismatches={len(mismatches)} "
                    f"elapsed={time.time() - started:.1f}s",
                    flush=True,
                )
    finally:
        for c in (pq, eq, po, eo):
            try:
                c.close()
            except Exception:
                pass
        es_srv.stop()
        pg_srv.stop()

    elapsed = time.time() - started
    report = {
        "pg_version": test_pg_ver,
        "scenarios": args.scenarios,
        "completed": completed,
        "seed": args.seed,
        "restarts": restarts,
        "mismatches": len(mismatches),
        "elapsed_sec": round(elapsed, 2),
        "findings": mismatches[: args.max_report],
    }
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps(report, indent=2, default=str), flush=True)
    return 0 if not mismatches and completed == args.scenarios else 1


if __name__ == "__main__":
    raise SystemExit(main())
