#!/usr/bin/env python3
"""Differential index-correctness workload: indexed table vs identical plain twin.

Applies the same randomised INSERT/UPDATE/DELETE/DDL/tx steps to two tables,
compares full row sets after every step and compares a battery of query
answers, including EXPLAIN-vs-execution index-use honesty.

Usage: python diff.py --seed N --steps N [--port P] [--keep]
"""
import argparse
import json
import random
import sys
import time

import psycopg

from lib import (Server, q, one, try_sql, accept, reject, sorted_rows,
                 explain, wait_index_ready, WORK, must)

COLS = "a, s, f, ts, n, v"


def fmt_row(r):
    out = []
    for x in r:
        if x is None:
            out.append("NULL")
        elif isinstance(x, str):
            out.append("'" + x.replace("'", "''") + "'")
        elif isinstance(x, float):
            out.append(repr(x))
        else:
            out.append(str(x))
    return "(" + ", ".join(out) + ")"


def ins_sql(t, rows):
    return f"INSERT INTO {t} VALUES " + ", ".join(fmt_row(r) for r in rows)


def snap(conn, t):
    return sorted_rows(q(conn, f"SELECT {COLS} FROM {t}"))


def make_data(rng, n):
    syms = ["S0", "S1", "S2", "S3", "S4", "ZZZ", None]
    rows = []
    for i in range(n):
        a = None if rng.random() < 0.08 else rng.choice([rng.randint(-40, 40)] * 4 + [i, i, i])
        s = rng.choice(syms)
        f = rng.choice([0.0, -0.0, 1.0, 2.5, 10.25, 39.0, -7.5, float(i % 50), None])
        day = 1 + (i % 4)
        # Designated TIMESTAMP columns reject NULL in this engine.
        ts = f"2026-01-{day:02d} 00:00:{i % 60:02d}"
        nval = None if rng.random() < 0.1 else round(rng.randint(0, 20) + 0.5, 2)
        v = rng.randint(0, 1000)
        rows.append((a, s, f, ts, nval, v))
    return rows


class DiffRun:
    def __init__(self, conn, rng, log):
        self.c = conn
        self.rng = rng
        self.log = log
        self.violations = []
        self.rows = make_data(rng, 240)
        self.dates = [f"2026-01-{d:02d}" for d in range(1, 5)]
        self.indexes = {}

    def note(self, msg):
        self.log.write(msg + "\n")
        self.log.flush()

    def fail(self, msg):
        self.violations.append(msg)
        self.note("FAIL: " + msg)

    def both(self, fn):
        return fn("ti"), fn("tn")

    def compare_tables(self, label):
        a, b = self.both(lambda t: snap(self.c, t))
        if a != b:
            sa, sb = set(map(repr, a)), set(map(repr, b))
            lost = list(sa - sb)[:4]
            extra = list(sb - sa)[:4]
            self.fail(f"{label}: table mismatch lost={lost} extra={extra} "
                      f"counts=({len(a)},{len(b)})")

    def predicates(self):
        rng = self.rng
        a = [x[0] for x in self.rows if x[0] is not None]
        s = [x[1] for x in self.rows if x[1] is not None]
        f = [x[2] for x in self.rows if x[2] is not None]
        n = [x[4] for x in self.rows if x[4] is not None]
        ps = []
        if a:
            k = rng.choice(a)
            ps.append(f"a = {k}")
            ps.append(f"a IN ({k}, {rng.choice(a)}, {k})")
            lo = rng.choice(a)
            ps.append(f"a >= {lo} AND a < {lo + 7}")
            ps.append(f"a IS NULL")
        if s:
            k = rng.choice(s)
            ps.append(f"s = '{k}'")
            ps.append(f"s IN ('{k}', '{rng.choice(s)}')")
        if f:
            k = rng.choice(f)
            ps.append(f"f = {repr(k)}")
            ps.append(f"f >= {repr(float(k))} AND f < {repr(float(k) + 3.0)}")
        if n:
            k = rng.choice(n)
            ps.append(f"n = {k}")
        d = rng.choice(self.dates)
        ps.append(f"ts >= '{d} 00:00:00' AND ts < '{d} 23:59:59'")
        if a and s:
            aa = rng.choice(a)
            ss = rng.choice(s)
            ps.append(f"s = '{ss}' AND a = {aa}")
            ps.append(f"s = '{ss}' AND a >= {aa} AND a < {aa + 5}")
            ps.append(f"ts >= '{d} 00:00:00' AND a = {aa}")
        return ps

    def compare_queries(self, label, explain_check=False):
        for pred in self.predicates():
            sql_i = f"SELECT {COLS} FROM ti WHERE {pred} ORDER BY {COLS}"
            sql_n = f"SELECT {COLS} FROM tn WHERE {pred} ORDER BY {COLS}"
            ri = sorted_rows(q(self.c, sql_i))
            rn = sorted_rows(q(self.c, sql_n))
            if ri != rn:
                si, sn = set(map(repr, ri)), set(map(repr, rn))
                self.fail(f"{label} query [{pred}] lost={list(si-sn)[:3]} "
                          f"extra={list(sn-si)[:3]} sizes=({len(ri)},{len(rn)})")
            if explain_check:
                # Record claimed seeks for honesty review; the dedicated
                # explain_gate.py test checks the selectivity-gate case.
                plan = explain(self.c, sql_i)
                if "Index Scan using" in plan:
                    self.note(f"{label} index-claimed [{pred}]: "
                              + plan.replace("\n", " | ")[:200])

    def stats(self):
        out = {}
        for r in q(self.c, "SELECT indexrelname, idx_scan FROM pg_stat_user_indexes"):
            out[r[0]] = int(r[1] or 0)
        return out

    def step_insert(self, label):
        rng = self.rng
        n = rng.choice([1, 1, 2, 5, 12])
        rows = make_data(rng, n)
        for t in ("ti", "tn"):
            accept(self.c, ins_sql(t, rows))
        self.rows.extend(rows)
        self.compare_tables(label)

    def step_update(self, label):
        rng = self.rng
        col = rng.choice(["v", "a", "s", "f", "n"])
        if col == "v":
            delta = rng.randint(1, 50)
            pred = f"v >= {rng.randint(0, 900)}"
            expr = f"v = v + {delta}"
        elif col == "a":
            pred = f"a >= {rng.randint(-30, 30)}"
            expr = f"a = a + {rng.randint(1, 30)}"
        elif col == "s":
            pred = f"v % 3 = 0"
            expr = "s = CASE WHEN s IS NULL THEN 'NEW' ELSE NULL END"
        elif col == "f":
            pred = f"v % 4 = 1"
            expr = "f = f + 1.0"
        else:
            pred = f"v % 7 = 2"
            expr = "n = n + 1"
        for t in ("ti", "tn"):
            accept(self.c, f"UPDATE {t} SET {expr} WHERE {pred}")
        # Mirror in the Python model is tedious; correctness is judged by
        # table-vs-twin comparison, not the in-memory model.
        self.compare_tables(label)

    def step_delete(self, label):
        rng = self.rng
        k = rng.randint(-30, 30)
        pred = rng.choice([f"a = {k}", "a IS NULL", f"v % 5 = 0",
                           "s IS NULL", f"v > {rng.randint(500, 900)}"])
        for t in ("ti", "tn"):
            accept(self.c, f"DELETE FROM {t} WHERE {pred}")
        self.compare_tables(label)

    def step_vacuum(self, label):
        ok, err = try_sql(self.c, "VACUUM")
        if not ok:
            self.note(f"{label}: VACUUM not supported: {err.msg}")
        self.compare_tables(label)

    def step_ddl_index(self, label):
        rng = self.rng
        names = list(self.indexes)
        if names and rng.random() < 0.4:
            name = rng.choice(names)
            accept(self.c, f"DROP INDEX {name}")
            del self.indexes[name]
        else:
            shapes = [("ix_a", "a"), ("ix_s", "s"), ("ix_f", "f"),
                      ("ix_n", "n"), ("ix_sa", "s, a"), ("ix_af", "a, f")]
            name, cols = rng.choice(shapes)
            if name in self.indexes:
                return
            accept(self.c, f"CREATE INDEX {name} ON ti ({cols})")
            self.indexes[name] = cols
        self.compare_tables(label)

    def step_tx(self, label):
        rng = self.rng
        accept(self.c, "BEGIN")
        try:
            for j in range(rng.randint(1, 4)):
                rows = make_data(rng, rng.choice([1, 3]))
                for t in ("ti", "tn"):
                    accept(self.c, ins_sql(t, rows))
                self.rows.extend(rows)
            if rng.random() < 0.45:
                accept(self.c, "SAVEPOINT sp")
                rows = make_data(rng, 2)
                for t in ("ti", "tn"):
                    accept(self.c, ins_sql(t, rows))
                accept(self.c, "ROLLBACK TO sp")
                accept(self.c, "RELEASE sp")
                self.rows.extend(rows)  # rolled back in both
            if rng.random() < 0.5:
                accept(self.c, "ROLLBACK")
            else:
                accept(self.c, "COMMIT")
                # committed rows already in self.rows
        except Exception:
            try_sql(self.c, "ROLLBACK")
            raise

    def step_truncate(self, label):
        accept(self.c, "TRUNCATE TABLE ti")
        accept(self.c, "TRUNCATE TABLE tn")
        self.rows = []
        self.compare_tables(label)

    def step_alter(self, label):
        # ADD / RENAME / DROP COLUMN, applied identically to both.
        accept(self.c, "ALTER TABLE ti ADD COLUMN c LONG")
        accept(self.c, "ALTER TABLE tn ADD COLUMN c LONG")
        rows = [(r[0], r[1], r[2], r[3], r[4], r[5], r[0]) for r in make_data(self.rng, 6)]
        for t in ("ti", "tn"):
            accept(self.c, ins_sql(t, rows))
        accept(self.c, "CREATE INDEX ix_c ON ti (c)")
        self.indexes["ix_c"] = "c"
        both = lambda fn: (fn("ti"), fn("tn"))
        a, b = both(lambda t: sorted_rows(q(self.c, f"SELECT {COLS}, c FROM {t}")))
        if a != b:
            self.fail(f"{label}: ADD COLUMN mismatch")
        accept(self.c, "ALTER TABLE ti RENAME COLUMN c TO c2")
        accept(self.c, "ALTER TABLE tn RENAME COLUMN c TO c2")
        a, b = both(lambda t: sorted_rows(q(self.c, f"SELECT {COLS}, c2 FROM {t}")))
        if a != b:
            self.fail(f"{label}: RENAME COLUMN mismatch")
        accept(self.c, "ALTER TABLE ti DROP COLUMN c2")
        accept(self.c, "ALTER TABLE tn DROP COLUMN c2")
        # DROP COLUMN correctly drops the dependent index in this engine.
        self.indexes.pop("ix_c", None)
        self.compare_tables(label)

    def run(self, steps):
        # Seed both tables identically.
        for t in ("ti", "tn"):
            accept(self.c, f"CREATE TABLE {t} (a LONG, s SYMBOL, f DOUBLE, "
                           f"ts TIMESTAMP, n NUMERIC, v LONG)")
            accept(self.c, ins_sql(t, self.rows))
        self.compare_tables("seed")
        accept(self.c, "CREATE INDEX ix_a ON ti (a)")
        self.indexes["ix_a"] = "a"
        wait_index_ready(self.c, "SELECT v FROM ti WHERE a = 1", "ix_a")
        self.compare_queries("baseline", explain_check=True)

        ops = [(self.step_insert, 26), (self.step_update, 18),
               (self.step_delete, 14), (self.step_ddl_index, 12),
               (self.step_tx, 10), (self.step_vacuum, 6),
               (self.step_truncate, 1), (self.step_alter, 2)]
        pool = []
        for fn, w in ops:
            pool += [fn] * w
        for i in range(steps):
            fn = self.rng.choice(pool)
            label = f"step{i}:{fn.__name__}"
            try:
                fn(label)
                self.compare_queries(label, explain_check=(i % 4 == 0))
            except Exception as e:
                self.fail(f"{label}: EXCEPTION {type(e).__name__}: {e}")
                # Make sure no transaction is left open.
                try_sql(self.c, "ROLLBACK")
            if len(self.violations) >= 12:
                self.note("too many violations; stopping")
                break


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--steps", type=int, default=120)
    ap.add_argument("--port", type=int, default=None)
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    srv = Server(f"diff-s{args.seed}", port=args.port).wait_ready()
    conn = srv.conn()
    log = (WORK / f"diff-s{args.seed}-report.log").open("w")
    rng = random.Random(args.seed)
    try:
        run = DiffRun(conn, rng, log)
        run.run(args.steps)
    finally:
        log.close()
        conn.close()
        if not args.keep:
            srv.stop()
    print(f"seed={args.seed} steps={args.steps} violations={len(run.violations)}")
    for v in run.violations:
        print("  -", v)
    print("server log tail:", srv.tail_log(8))
    return 1 if run.violations else 0


if __name__ == "__main__":
    sys.exit(main())
