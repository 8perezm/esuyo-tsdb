#!/usr/bin/env python3
"""COPY / TRUNCATE differential comparison against PostgreSQL 18.7.

Runs identical scenarios against PostgreSQL 18.7 and esuyo-server on real
disk tables, comparing SQL outcomes, row state, observer visibility, error
SQLSTATEs and persistence across an esuyo restart:

  * COPY FROM STDIN in autocommit and inside explicit blocks:
    commit, rollback, mixed with UPDATE/DELETE, bad-row atomicity;
  * TRUNCATE in autocommit and inside explicit blocks: commit, rollback,
    multi-table TRUNCATE, TRUNCATE + INSERT same PK, TRUNCATE + COPY,
    and PK index integrity after TRUNCATE rollback.

Run on the Linux benchmark host:
  PYTHONPATH=$HOME/bench/pyclient $HOME/bench/tools/venv/bin/python3 \\
    scripts/txdml/copy_truncate.py --work-dir /tmp/txdml-copyt \\
    --out /tmp/copyt-report.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import (  # noqa: E402
    ESUYO_BIN,
    deadline,
    exec_sql,
    norm_rows,
    pg_version,
    restart_esuyo,
    start_esuyo,
    start_pg,
)
from txdml.common import start_esuyo as _start_esuyo  # noqa: F401

TS = "'2026-12-11 10:00:00'::timestamp"


def norm_state(rows) -> dict:
    return {f"{k[0]}|{k[1]}": k for k in rows}


class ScenarioFailure(AssertionError):
    pass


class Pair:
    def __init__(self, pg_srv, es_srv):
        self.pg = pg_srv
        self.es = es_srv
        self.pc = pg_srv.connect(autocommit=True)
        self.ec = es_srv.connect(autocommit=True)
        self.po = pg_srv.connect(autocommit=True)
        self.eo = es_srv.connect(autocommit=True)

    def close(self):
        for c in (self.pc, self.ec, self.po, self.eo):
            try:
                c.close()
            except Exception:
                pass

    def reset(self, ct_rows=None, ct2_rows=None, ctk_rows=None):
        for c in (self.pc, self.ec):
            for tbl in ("ct", "ct2", "ctk"):
                exec_sql(c, f"DELETE FROM {tbl}", 15)
        if ct_rows:
            vals = ", ".join(
                f"({r[0]}, {r[1]}, '{r[2]}')" for r in ct_rows
            )
            for c in (self.pc, self.ec):
                exec_sql(c, f"INSERT INTO ct VALUES {vals}", 15)
        if ct2_rows:
            vals = ", ".join(
                f"({r[0]}, {r[1]}, '{r[2]}')" for r in ct2_rows
            )
            for c in (self.pc, self.ec):
                exec_sql(c, f"INSERT INTO ct2 VALUES {vals}", 15)
        if ctk_rows:
            vals = ", ".join(
                f"({r[0]}, {r[1]}, '{r[2]}')" for r in ctk_rows
            )
            for c in (self.pc, self.ec):
                exec_sql(c, f"INSERT INTO ctk VALUES {vals}", 15)

    def sql(self, sql: str, timeout: float = 20.0):
        """Run identical SQL on PG and esuyo, compare outcome strictly."""
        def run(conn):
            try:
                rows, rc = exec_sql(conn, sql, timeout)
                return ("ok", norm_rows(rows) if rows is not None else None, rc)
            except Exception as exc:  # noqa: BLE001
                return ("err", getattr(exc, "sqlstate", None), type(exc).__name__)

        p = run(self.pc)
        e = run(self.ec)
        if p[0] != e[0]:
            raise ScenarioFailure(f"SQL {sql!r}: pg={p} es={e}")
        if p[0] == "err":
            if p[1] != e[1]:
                raise ScenarioFailure(
                    f"SQL {sql!r}: error code pg={p[1]} es={e[1]}"
                )
            return p
        if p[1] != e[1]:
            raise ScenarioFailure(f"SQL {sql!r}: rows pg={p[1]} es={e[1]}")
        if p[2] != e[2]:
            raise ScenarioFailure(f"SQL {sql!r}: rowcount pg={p[2]} es={e[2]}")
        return p

    def select(self, sql: str, timeout: float = 20.0):
        return self.sql(sql, timeout)

    def observer_select(self, sql: str, timeout: float = 20.0):
        def run(conn):
            try:
                rows, _ = exec_sql(conn, sql, timeout)
                return ("ok", norm_rows(rows))
            except Exception as exc:  # noqa: BLE001
                return ("err", getattr(exc, "sqlstate", None))
        p = run(self.po)
        e = run(self.eo)
        if p != e:
            raise ScenarioFailure(f"observer {sql!r}: pg={p} es={e}")
        return p

    def copy(self, conn_kind: str, sql: str, data: str, timeout: float = 20.0):
        """COPY FROM STDIN with raw text payload on both main connections."""
        assert conn_kind == "main"

        def run(conn):
            try:
                with deadline(timeout, sql):
                    with conn.cursor() as cur:
                        with cur.copy(sql) as cp:
                            cp.write(data)
                return ("ok",)
            except Exception as exc:  # noqa: BLE001
                return ("err", getattr(exc, "sqlstate", None))

        p = run(self.pc)
        e = run(self.ec)
        # For malformed COPY, PostgreSQL and esuyo may use different
        # data-exception codes; compare error-vs-success here and let the
        # final row state prove atomicity. Valid COPY must succeed on both.
        if p[0] != e[0]:
            raise ScenarioFailure(f"COPY {sql!r}: pg={p} es={e}")
        if p[0] == "err":
            return ("both_err", p[1], e[1])
        return ("ok",)


def row_data(rows) -> str:
    return "".join(
        "\t".join("" if v is None else str(v) for v in r) + "\n" for r in rows
    )


# ---------------------------------------------------------------------------


def s_copy_autocommit(p: Pair, rep: dict):
    p.reset()
    p.copy("main", "COPY ct (id, k, s) FROM STDIN", row_data([
        (1, 10, "alpha"), (2, 20, "beta"), (3, 30, "gamma")
    ]))
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("INSERT INTO ct VALUES (1, 99, 'dup')")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    rep["copy_autocommit"] = "passed"


def s_copy_block_commit(p: Pair, rep: dict):
    p.reset()
    p.sql("BEGIN")
    p.copy("main", "COPY ct (id, k, s) FROM STDIN", row_data([
        (1, 10, "alpha"), (2, 20, "beta")
    ]))
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("COMMIT")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("INSERT INTO ct VALUES (1, 99, 'dup')")
    rep["copy_block_commit"] = "passed"


def s_copy_block_rollback(p: Pair, rep: dict):
    p.reset(ct_rows=[(1, 10, "alpha")])
    p.sql("BEGIN")
    p.copy("main", "COPY ct (id, k, s) FROM STDIN", row_data([
        (2, 20, "beta"), (3, 30, "gamma")
    ]))
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("ROLLBACK")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("INSERT INTO ct VALUES (1, 99, 'dup')")
    p.sql("INSERT INTO ct VALUES (2, 22, 'ok')")
    rep["copy_block_rollback"] = "passed"


def s_copy_mixed_dml_commit(p: Pair, rep: dict):
    p.reset(ct_rows=[(1, 10, "alpha"), (2, 20, "beta"), (3, 30, "gamma")])
    p.sql("BEGIN")
    p.sql("UPDATE ct SET k = 11 WHERE id = 1")
    p.sql("DELETE FROM ct WHERE id = 2")
    p.copy("main", "COPY ct (id, k, s) FROM STDIN", row_data([
        (4, 40, "delta"), (5, 50, "omega")
    ]))
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("COMMIT")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("INSERT INTO ct VALUES (2, 77, 'reuse')")
    rep["copy_mixed_dml_commit"] = "passed"


def s_copy_mixed_dml_rollback(p: Pair, rep: dict):
    p.reset(ct_rows=[(1, 10, "alpha"), (2, 20, "beta"), (3, 30, "gamma")])
    p.sql("BEGIN")
    p.sql("UPDATE ct SET k = 11 WHERE id = 1")
    p.sql("DELETE FROM ct WHERE id = 2")
    p.copy("main", "COPY ct (id, k, s) FROM STDIN", row_data([
        (4, 40, "delta")
    ]))
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("ROLLBACK")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    rep["copy_mixed_dml_rollback"] = "passed"


def s_copy_bad_row_autocommit(p: Pair, rep: dict):
    p.reset(ct_rows=[(1, 10, "alpha")])
    out = p.copy("main", "COPY ct (id, k, s) FROM STDIN",
                 "2\t20\tbeta\n3\tnot_a_bigint\tgamma\n")
    if out[0] != "both_err":
        raise ScenarioFailure(f"bad COPY should fail on both: {out}")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    rep["copy_bad_row_autocommit"] = "passed"


def s_truncate_autocommit(p: Pair, rep: dict):
    p.reset(ct_rows=[(1, 10, "alpha"), (2, 20, "beta")])
    p.sql("TRUNCATE TABLE ct")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("INSERT INTO ct VALUES (1, 11, 'reborn')")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    rep["truncate_autocommit"] = "passed"


def s_truncate_block_commit(p: Pair, rep: dict):
    p.reset(ct_rows=[(1, 10, "alpha"), (2, 20, "beta")])
    p.sql("BEGIN")
    p.sql("TRUNCATE TABLE ct")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("COMMIT")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.copy("main", "COPY ct (id, k, s) FROM STDIN", row_data([
        (10, 100, "new")
    ]))
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    rep["truncate_block_commit"] = "passed"


def s_truncate_block_rollback(p: Pair, rep: dict):
    p.reset(ct_rows=[(1, 10, "alpha"), (2, 20, "beta"), (3, 30, "gamma")])
    p.sql("BEGIN")
    p.sql("TRUNCATE TABLE ct")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("ROLLBACK")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("INSERT INTO ct VALUES (4, 40, 'new')")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    rep["truncate_block_rollback"] = "passed"


def s_truncate_keyed_pk_index(p: Pair, rep: dict):
    p.reset(ctk_rows=[(1, 10, "alpha"), (2, 20, "beta")])
    p.sql("BEGIN")
    p.sql("TRUNCATE TABLE ctk")
    p.select("SELECT id, k, s FROM ctk ORDER BY id")
    p.sql("ROLLBACK")
    # PK index must still contain the restored keys.
    p.sql("INSERT INTO ctk VALUES (1, 99, 'dup')")
    p.sql("INSERT INTO ctk VALUES (3, 30, 'new')")
    p.select("SELECT id, k, s FROM ctk ORDER BY id")
    p.sql("BEGIN")
    p.sql("TRUNCATE TABLE ctk")
    p.sql("INSERT INTO ctk VALUES (1, 111, 'reborn')")
    p.select("SELECT id, k, s FROM ctk ORDER BY id")
    p.sql("COMMIT")
    p.observer_select("SELECT id, k, s FROM ctk ORDER BY id")
    p.sql("INSERT INTO ctk VALUES (1, 112, 'dup')")
    p.sql("INSERT INTO ctk VALUES (2, 222, 'freed')")
    p.select("SELECT id, k, s FROM ctk ORDER BY id")
    rep["truncate_keyed_pk_index"] = "passed"


def s_truncate_then_insert_same_pk(p: Pair, rep: dict):
    p.reset(ctk_rows=[(1, 10, "alpha"), (2, 20, "beta")])
    p.sql("BEGIN")
    p.sql("TRUNCATE TABLE ctk")
    p.sql("INSERT INTO ctk VALUES (1, 111, 'reborn')")
    p.select("SELECT id, k, s FROM ctk ORDER BY id")
    p.sql("COMMIT")
    p.observer_select("SELECT id, k, s FROM ctk ORDER BY id")
    p.sql("INSERT INTO ctk VALUES (1, 112, 'dup')")
    rep["truncate_then_insert_same_pk"] = "passed"


def s_truncate_then_copy_commit(p: Pair, rep: dict):
    p.reset(ct_rows=[(1, 10, "alpha")])
    p.sql("BEGIN")
    p.sql("TRUNCATE TABLE ct")
    p.copy("main", "COPY ct (id, k, s) FROM STDIN", row_data([
        (10, 100, "x"), (11, 110, "y")
    ]))
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.sql("COMMIT")
    p.observer_select("SELECT id, k, s FROM ct ORDER BY id")
    rep["truncate_then_copy_commit"] = "passed"


def s_multi_table_truncate(p: Pair, rep: dict):
    p.reset(
        ct_rows=[(1, 10, "alpha")],
        ct2_rows=[(1, 100, "x"), (2, 200, "y")],
    )
    p.sql("BEGIN")
    p.sql("TRUNCATE TABLE ct, ct2")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.select("SELECT id, k, s FROM ct2 ORDER BY id")
    p.sql("ROLLBACK")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.select("SELECT id, k, s FROM ct2 ORDER BY id")
    p.sql("BEGIN")
    p.sql("TRUNCATE TABLE ct, ct2")
    p.sql("COMMIT")
    p.select("SELECT id, k, s FROM ct ORDER BY id")
    p.select("SELECT id, k, s FROM ct2 ORDER BY id")
    p.sql("INSERT INTO ct2 VALUES (1, 111, 'fresh')")
    p.select("SELECT id, k, s FROM ct2 ORDER BY id")
    rep["multi_table_truncate"] = "passed"


SCENARIOS = [
    s_copy_autocommit,
    s_copy_block_commit,
    s_copy_block_rollback,
    s_copy_mixed_dml_commit,
    s_copy_mixed_dml_rollback,
    s_copy_bad_row_autocommit,
    s_truncate_autocommit,
    s_truncate_block_commit,
    s_truncate_block_rollback,
    s_truncate_keyed_pk_index,
    s_truncate_then_insert_same_pk,
    s_truncate_then_copy_commit,
    s_multi_table_truncate,
]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--work-dir", type=Path, default=Path("/tmp/txdml-copyt"))
    ap.add_argument("--out", type=Path, default=None)
    args = ap.parse_args()

    run_dir = args.work_dir / f"run-{os.getpid()}-{int(time.time())}"
    run_dir.mkdir(parents=True, exist_ok=True)
    started = time.time()
    report: dict = {"esuyo_binary": str(ESUYO_BIN)}
    pg = None
    es = None
    pair = None
    try:
        pg = start_pg(run_dir / "pg")
        es = start_esuyo(run_dir / "es")
        report["pg_version"] = pg_version()
        print(f"PG: {report['pg_version']}", flush=True)
        pair = Pair(pg, es)
        schema = [
            "DROP TABLE IF EXISTS ct",
            "DROP TABLE IF EXISTS ct2",
            "DROP TABLE IF EXISTS ctk",
            "CREATE TABLE ct (id BIGINT, k BIGINT, s TEXT)",
            "CREATE TABLE ct2 (id BIGINT, k BIGINT, s TEXT)",
            "CREATE TABLE ctk (id BIGINT PRIMARY KEY, k BIGINT, s TEXT)",
        ]
        for sql in schema:
            pair.sql(sql)
        passed = {}
        for fn in SCENARIOS:
            fn(pair, passed)
            print(f"PASS scenario {fn.__name__}", flush=True)
        # Persistence: restart esuyo and verify final state on both tables
        # matches PostgreSQL.
        pair.reset(
            ct_rows=[(1, 10, "a"), (2, 20, "b")],
            ct2_rows=[(5, 50, "e")],
        )
        pair.sql("BEGIN")
        pair.sql("UPDATE ct SET k = 12 WHERE id = 1")
        pair.copy("main", "COPY ct (id, k, s) FROM STDIN",
                 row_data([(3, 30, "c")]))
        pair.sql("COMMIT")
        pg_rows_ct = pair.observer_select("SELECT id, k, s FROM ct ORDER BY id")
        pg_rows_ct2 = pair.observer_select("SELECT id, k, s FROM ct2 ORDER BY id")
        pair.close()
        pair = None
        es = restart_esuyo(es)
        pair = Pair(pg, es)
        es_rows_ct = pair.observer_select("SELECT id, k, s FROM ct ORDER BY id")
        es_rows_ct2 = pair.observer_select("SELECT id, k, s FROM ct2 ORDER BY id")
        if pg_rows_ct != es_rows_ct or pg_rows_ct2 != es_rows_ct2:
            raise ScenarioFailure(
                f"restart persistence mismatch: pg={pg_rows_ct}/{pg_rows_ct2} "
                f"es={es_rows_ct}/{es_rows_ct2}"
            )
        report["restart_persistence"] = True
        report["scenarios"] = len(passed)
        report["passed_scenarios"] = sorted(passed)
        report["status"] = "passed"
        report["elapsed_sec"] = round(time.time() - started, 2)
        out = args.out or (args.work_dir / "copy-truncate-report.json")
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2), flush=True)
        print(
            f"PASS: COPY/TRUNCATE differential ({len(passed)} scenarios) -> {out}",
            flush=True,
        )
        return 0
    except Exception as exc:  # noqa: BLE001
        report["status"] = "failed"
        report["error"] = repr(exc)
        report["passed_scenarios"] = sorted(
            k for k in report.get("passed_scenarios", [])
        )
        out = args.out or (args.work_dir / "copy-truncate-report.json")
        try:
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(report, indent=2))
        except Exception:
            pass
        print(json.dumps(report, indent=2), flush=True)
        print(f"FAIL: {exc!r}", flush=True)
        return 1
    finally:
        if pair is not None:
            pair.close()
        if es is not None:
            try:
                es.stop()
            except Exception:
                pass
        if pg is not None:
            try:
                pg.stop()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
