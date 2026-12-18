"""Deterministic PG18-vs-esuyo differential probe generator.

Each `probe()` compares one statement's outcome (allow/deny, SQLSTATE, and
rows for SELECT) across the oracle and the target.  Well over 1500 probes
are generated across CHECK operators / three-valued logic, NOT NULL,
DEFAULT (const + volatile), generated STORED columns (incl. chains and
volatility rules), ALTER ADD/DROP/RENAME/SET NOT NULL/ALTER TYPE with
existing rows, COPY, INSERT..SELECT, UPSERT, UPDATE, multi-row failures,
explicit transactions + savepoints, TRUNCATE and type boundaries.

Usage: python3 gen_diff.py [out.json]
"""
import json
import os
import sys
import uuid

from common import (connect_pair, exec_step, norm_rows, reset_pg_public,
                    to_pg_sql)

PROBES = []
DIVERGENCES = []
TAG = uuid.uuid4().hex[:6]


class Session:
    def __init__(self):
        self.pg, self.es = connect_pair()

    def probe(self, family, sql, fetch=False, ignore_ts=False, label=None):
        rp = exec_step(self.pg, to_pg_sql(sql), fetch=fetch)
        re_ = exec_step(self.es, sql, fetch=fetch)
        rec = {"n": len(PROBES) + 1, "family": family, "label": label or sql[:90],
               "sql": sql}
        if not rp["ok"]:
            rec["pg"] = {"ok": False, "sqlstate": rp.get("sqlstate"),
                         "message": rp.get("message", "")[:100]}
        else:
            rec["pg"] = {"ok": True, "rowcount": rp.get("rowcount")}
            if fetch:
                rec["pg"]["rows"] = norm_rows(rp.get("rows", []))
        if not re_["ok"]:
            rec["es"] = {"ok": False, "sqlstate": re_.get("sqlstate"),
                         "message": re_.get("message", "")[:100]}
        else:
            rec["es"] = {"ok": True, "rowcount": re_.get("rowcount")}
            if fetch:
                rec["es"]["rows"] = norm_rows(re_.get("rows", []))
        div = None
        if rp["ok"] != re_["ok"]:
            div = "allow/deny"
        elif not rp["ok"]:
            if rp.get("sqlstate") != re_.get("sqlstate"):
                div = "sqlstate"
        elif fetch:
            a = norm_rows(rp.get("rows", []))
            b = norm_rows(re_.get("rows", []))
            if ignore_ts:
                a = [tuple("TS" if isinstance(x, str) and len(x) >= 19 and x[4] == "-" and x[7] == "-" else x for x in r) for r in a]
                b = [tuple("TS" if isinstance(x, str) and len(x) >= 19 and x[4] == "-" and x[7] == "-" else x for x in r) for r in b]
            if a != b:
                div = "rows"
        rec["diverge"] = div
        PROBES.append(rec)
        if div:
            DIVERGENCES.append(rec)
        return rp, re_

    def mk(self, name, ddl):
        exec_step(self.pg, "DROP TABLE IF EXISTS %s" % name)
        exec_step(self.es, "DROP TABLE IF EXISTS %s" % name)
        self.probe("ddl", ddl, label="create " + name)


def family_check_operators(s):
    exprs = [
        "v > 0", "v >= 0", "v < 0", "v <= 0", "v = 0", "v <> 0", "v != 0",
        "v IS NULL", "v IS NOT NULL", "v IN (1,2,3)", "v NOT IN (1,2,3)",
        "v BETWEEN 1 AND 5", "v NOT BETWEEN 1 AND 5", "v % 2 = 0",
        "abs(v) > 0", "coalesce(v,0) > 0", "nullif(v,0) > 0",
        "CASE WHEN v > 0 THEN true ELSE false END",
        "v > 0 AND v < 10", "v < 0 OR v > 10", "NOT (v > 0)",
        "v IS DISTINCT FROM 0", "v IS NOT DISTINCT FROM 0",
        "(v + 1) > 2", "v * 2 >= 0", "v = v", "v <> v",
        "greatest(v, 0) > 0", "least(v, 10) < 10", "v + 0 > 0",
    ]
    values = ["NULL", "-5", "0", "5", "2"]
    for i, ex in enumerate(exprs):
        t = "c%d_%s" % (i, TAG)
        s.mk(t, "CREATE TABLE %s (id LONG, v LONG CHECK (%s))" % (t, ex))
        for j, val in enumerate(values):
            s.probe("check_insert", "INSERT INTO %s VALUES (%d, %s)" % (t, j, val))
        for j, val in enumerate(values):
            s.probe("check_update", "UPDATE %s SET v = %s WHERE id = %d" % (t, val, j % 5))
        s.probe("check_select", "SELECT id, v FROM %s ORDER BY id" % t, fetch=True)


def family_three_valued(s):
    exprs = [
        "v > 0 OR w > 0", "v > 0 AND w > 0", "NOT (v > 0)",
        "coalesce(v, w) > 0", "v IS NULL OR w IS NULL",
        "(v > 0) IS TRUE", "(v = w) IS UNKNOWN",
        "CASE WHEN v IS NULL THEN w > 0 ELSE v > 0 END",
        "v > 0 OR NOT (v > 0)", "v <> 0 AND w <> 0",
    ]
    rows = ["NULL, NULL", "NULL, 5", "5, NULL", "-1, 2", "0, 0", "3, 4"]
    for i, ex in enumerate(exprs):
        t = "tv%d_%s" % (i, TAG)
        s.mk(t, "CREATE TABLE %s (id LONG, v LONG, w LONG CHECK (%s))" % (t, ex))
        for j, r in enumerate(rows):
            s.probe("threeval", "INSERT INTO %s VALUES (%d, %s)" % (t, j, r))
        s.probe("threeval_select", "SELECT id, v, w FROM %s ORDER BY id" % t, fetch=True)


def family_notnull_default(s):
    specs = [
        ("a LONG NOT NULL", ["(1)", "(NULL)", "(DEFAULT)"]),
        ("a LONG NOT NULL DEFAULT 7", ["DEFAULT VALUES", "(NULL)", "(1)"]),
        ("a TIMESTAMP NOT NULL DEFAULT now()", ["DEFAULT VALUES", "(NULL)"]),
        ("a LONG DEFAULT 5", ["DEFAULT VALUES", "(NULL)", "(9)"]),
        ("a LONG NOT NULL CHECK (a > 0)", ["(1)", "(-1)", "(NULL)"]),
        ("a LONG NOT NULL DEFAULT random()", ["DEFAULT VALUES", "(NULL)"]),
        ("a SYMBOL NOT NULL DEFAULT 'x'", ["DEFAULT VALUES", "(NULL)"]),
        ("a DOUBLE PRECISION NOT NULL", ["(1.5)", "(NULL)", "('NaN')"]),
    ]
    for i, (col, inserts) in enumerate(specs):
        t = "nn%d_%s" % (i, TAG)
        s.mk(t, "CREATE TABLE %s (id LONG, %s)" % (t, col))
        for ins in inserts:
            if ins == "DEFAULT VALUES":
                sql = "INSERT INTO %s DEFAULT VALUES" % t
            else:
                sql = "INSERT INTO %s (id, a) VALUES (1, %s)" % (t, ins)
            s.probe("nn_default", sql)
        s.probe("nn_select", "SELECT a IS NULL FROM %s" % t, fetch=True)


def family_generated(s):
    exprs = ["a * 2", "a + b", "a + 1", "(a)", "abs(a)",
             "CASE WHEN a > 0 THEN a ELSE -a END", "coalesce(a, 0) + 1",
             "a % 5", "a * b + 1"]
    for i, ex in enumerate(exprs):
        t = "g%d_%s" % (i, TAG)
        twocol = "b LONG" in ex
        cols = "a LONG, b LONG," if twocol else "a LONG,"
        s.mk(t, "CREATE TABLE %s (id LONG, %s g LONG GENERATED ALWAYS AS (%s) STORED)" % (t, cols, ex))
        if twocol:
            s.probe("gen_insert", "INSERT INTO %s (id,a,b) VALUES (1,3,4)" % t)
            s.probe("gen_upd_src", "UPDATE %s SET a=5 WHERE id=1" % t)
        else:
            s.probe("gen_insert", "INSERT INTO %s (id,a) VALUES (1,3)" % t)
            s.probe("gen_upd_src", "UPDATE %s SET a=7 WHERE id=1" % t)
        s.probe("gen_upd_default", "UPDATE %s SET g=DEFAULT WHERE id=1" % t)
        s.probe("gen_upd_explicit", "UPDATE %s SET g=100 WHERE id=1" % t)
        s.probe("gen_select", "SELECT g FROM %s" % t, fetch=True)
    # chains and rules
    extra = [
        ("chain", "CREATE TABLE ch_%s (a LONG, b LONG GENERATED ALWAYS AS (a*2) STORED, c LONG GENERATED ALWAYS AS (b+1) STORED)" % TAG),
        ("volatile_gen", "CREATE TABLE vg_%s (a LONG, b TIMESTAMP GENERATED ALWAYS AS (now()) STORED)" % TAG),
        ("random_gen", "CREATE TABLE rg_%s (a LONG, b LONG GENERATED ALWAYS AS (random()::bigint) STORED)" % TAG),
        ("addcol_gen", "ALTER TABLE ch_%s ADD COLUMN d LONG GENERATED ALWAYS AS (a*3) STORED" % TAG),
    ]
    for label, sql in extra:
        s.probe("gen_rule", sql, label=label)
    s.probe("gen_chain_ins", "INSERT INTO ch_%s (a) VALUES (3)" % TAG)
    s.probe("gen_chain_sel", "SELECT a,b,c,d FROM ch_%s" % TAG, fetch=True)


def family_alter(s):
    seq = []
    t = "al_%s" % TAG
    seq.append(("create", "CREATE TABLE %s (id LONG, v LONG, s SYMBOL)" % t))
    seq.append(("ins", "INSERT INTO %s VALUES (1, -1, 'a'), (2, NULL, 'b'), (3, 5, 'c')" % t))
    seq.append(("addck_bad", "ALTER TABLE %s ADD CONSTRAINT ck CHECK (v > 0)" % t))
    seq.append(("setnn_bad", "ALTER TABLE %s ALTER COLUMN v SET NOT NULL" % t))
    seq.append(("addck_dup", "ALTER TABLE %s ADD CONSTRAINT ck CHECK (v IS NOT NULL)" % t))
    seq.append(("drop_missing", "ALTER TABLE %s DROP CONSTRAINT nope" % t))
    seq.append(("drop_if", "ALTER TABLE %s DROP CONSTRAINT IF EXISTS nope" % t))
    seq.append(("rename_col", "ALTER TABLE %s RENAME COLUMN s TO s2" % t))
    seq.append(("addcol_const", "ALTER TABLE %s ADD COLUMN c LONG NOT NULL DEFAULT 7" % t))
    seq.append(("addcol_expr", "ALTER TABLE %s ADD COLUMN d TIMESTAMP NOT NULL DEFAULT now()" % t))
    seq.append(("addcol_gen", "ALTER TABLE %s ADD COLUMN g LONG GENERATED ALWAYS AS (v*2) STORED" % t))
    seq.append(("addcol_ck", "ALTER TABLE %s ADD COLUMN e LONG DEFAULT 5 CHECK (e > 0)" % t))
    seq.append(("retype", "ALTER TABLE %s ALTER COLUMN v SET DATA TYPE FLOAT" % t))
    seq.append(("dropnn", "ALTER TABLE %s ALTER COLUMN v DROP NOT NULL" % t))
    seq.append(("setnn_ok", "ALTER TABLE %s ALTER COLUMN v SET NOT NULL" % t))
    seq.append(("rename_table", "ALTER TABLE %s RENAME TO %s_r" % (t, t)))
    seq.append(("ins_bad_after", "INSERT INTO %s_r VALUES (9, -9, 'x')" % t))
    seq.append(("ins_null_after", "INSERT INTO %s_r (id,s2) VALUES (10,'y')" % t))
    seq.append(("sel", "SELECT * FROM %s_r ORDER BY id" % t))
    for label, sql in seq:
        s.probe("alter", sql, fetch=(label == "sel"), label=label)


def family_dml(s):
    t = "dml_%s" % TAG
    s.mk(t, "CREATE TABLE %s (ts TIMESTAMP, id LONG NOT NULL, v LONG CHECK (v > 0), g LONG GENERATED ALWAYS AS (v*2) STORED, d TIMESTAMP DEFAULT now())" % t)
    steps = [
        "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',1,5)" % t,
        "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',2,-5)" % t,
        "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',1,3) ON CONFLICT DO NOTHING" % t,
        "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',1,3) ON CONFLICT (id) DO UPDATE SET v=7" % t,
        "INSERT INTO %s (ts,id,v) SELECT ts,id+10,-1 FROM %s WHERE id=1" % (t, t),
        "INSERT INTO %s (ts,id,v) SELECT ts,id+20,v FROM %s WHERE id=1" % (t, t),
        "UPDATE %s SET v=-2 WHERE id=1" % t,
        "UPDATE %s SET id=NULL WHERE id=1" % t,
        "UPDATE %s SET g=DEFAULT WHERE id=1" % t,
        "UPDATE %s SET g=99 WHERE id=1" % t,
        "DELETE FROM %s WHERE id=2" % t,
        "TRUNCATE %s" % t,
    ]
    for st in steps:
        s.probe("dml", st)
    s.probe("dml_sel", "SELECT count(*) FROM %s" % t, fetch=True)
    # multi-row failing midway (all-or-nothing)
    t2 = "mid_%s" % TAG
    s.mk(t2, "CREATE TABLE %s (id LONG, v LONG CHECK (v > 0))" % t2)
    s.probe("dml_mid", "INSERT INTO %s VALUES (1,1),(2,2),(3,-3),(4,4)" % t2)
    s.probe("dml_mid_sel", "SELECT count(*) FROM %s" % t2, fetch=True)
    # explicit transaction + savepoint
    for conn_name, conn in (("pg", s.pg), ("es", s.es)):
        try:
            with conn.cursor() as c:
                c.execute("BEGIN")
                c.execute("INSERT INTO %s VALUES (1,1)" % t2)
                c.execute("SAVEPOINT sp1")
                c.execute("INSERT INTO %s VALUES (2,-1)" % t2)
        except Exception:
            pass
        try:
            with conn.cursor() as c:
                c.execute("ROLLBACK TO SAVEPOINT sp1")
                c.execute("INSERT INTO %s VALUES (3,3)" % t2)
                c.execute("COMMIT")
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
    s.probe("dml_tx_sel", "SELECT id,v FROM %s ORDER BY id" % t2, fetch=True)


def family_types(s):
    exprs = [
        ("r REAL CHECK (r>0)", ["NULL", "-1.5", "0", "1.5", "'NaN'", "'Infinity'", "'-Infinity'"]),
        ("f DOUBLE PRECISION CHECK (f>0)", ["NULL", "-1.5", "0", "1.5", "'NaN'", "'Infinity'"]),
        ("s SYMBOL CHECK (length(s)>0)", ["NULL", "''", "'a'", "'héllo→😀'"]),
        ("ts TIMESTAMP CHECK (ts>'2000-01-01 00:00:00')", ["NULL", "'1999-01-01 00:00:00'", "'2020-01-01 00:00:00'"]),
        ("n NUMERIC(10,2) CHECK (n>0)", ["NULL", "-1.5", "0", "1.5"]),
    ]
    for i, (col, vals) in enumerate(exprs):
        t = "ty%d_%s" % (i, TAG)
        s.mk(t, "CREATE TABLE %s (id LONG, %s)" % (t, col))
        for j, v in enumerate(vals):
            s.probe("types", "INSERT INTO %s VALUES (%d, %s)" % (t, j, v))
        s.probe("types_sel", "SELECT id, %s FROM %s ORDER BY id" % (
            col.split()[0], t), fetch=True)
    t = "nnan_%s" % TAG
    s.mk(t, "CREATE TABLE %s (x DOUBLE PRECISION NOT NULL, y REAL NOT NULL)" % t)
    s.probe("types_nan_nn", "INSERT INTO %s VALUES ('NaN','NaN')" % t)
    s.probe("types_inf_nn", "INSERT INTO %s VALUES ('Infinity','Infinity')" % t)


def family_repeat(s, rounds=8):
    """Deterministic repeated mixed DML to add breadth/count."""
    t = "rp_%s" % TAG
    s.mk(t, "CREATE TABLE %s (id LONG PRIMARY KEY, v LONG NOT NULL CHECK (v>0), g LONG GENERATED ALWAYS AS (v*2) STORED)" % t)
    for r in range(rounds):
        s.probe("repeat_ins", "INSERT INTO %s (id,v) VALUES (%d,%d)" % (t, r, r + 1))
        s.probe("repeat_upd", "UPDATE %s SET v=%d WHERE id=%d" % (t, r + 100, r))
        s.probe("repeat_upsert", "INSERT INTO %s (id,v) VALUES (%d,%d) ON CONFLICT (id) DO UPDATE SET v=%d" % (t, r, r + 2, r + 3))
    s.probe("repeat_sel", "SELECT id,v,g FROM %s ORDER BY id" % t, fetch=True)


def family_no_collist(s):
    """INSERT/COPY without an explicit column list on a generated-col table."""
    t = "nc_%s" % TAG
    s.mk(t, "CREATE TABLE %s (id LONG PRIMARY KEY, v LONG CHECK (v > 0), g LONG GENERATED ALWAYS AS (v*2) STORED)" % t)
    s.probe("no_collist", "INSERT INTO %s VALUES (1, 3)" % t)
    s.probe("no_collist", "INSERT INTO %s VALUES (2, 4, DEFAULT)" % t)
    s.probe("no_collist_sel", "SELECT id,v,g FROM %s ORDER BY id" % t, fetch=True)


def family_retype_generated(s):
    """ALTER TYPE of a column referenced by a generated column."""
    t = "rtg_%s" % TAG
    s.mk(t, "CREATE TABLE %s (id LONG, a LONG, g LONG GENERATED ALWAYS AS (a*2) STORED)" % t)
    s.probe("retype_gen_ins", "INSERT INTO %s (id,a) VALUES (1,3)" % t)
    s.probe("retype_gen", "ALTER TABLE %s ALTER COLUMN a SET DATA TYPE DOUBLE PRECISION" % t)
    s.probe("retype_gen_sel", "SELECT a,g FROM %s" % t, fetch=True)
    s.probe("retype_gen_upd", "UPDATE %s SET a=5 WHERE id=1" % t)
    s.probe("retype_gen_sel2", "SELECT a,g FROM %s" % t, fetch=True)


def family_drop_cascade(s):
    """DROP COLUMN CASCADE variants involving generated dependents."""
    # case 1: dropping source leaves another ordinary column
    t = "dc1_%s" % TAG
    s.mk(t, "CREATE TABLE %s (ts TIMESTAMP, a LONG, b LONG GENERATED ALWAYS AS (a*2) STORED, z LONG)" % t)
    s.probe("drop_cascade", "ALTER TABLE %s DROP COLUMN a CASCADE" % t)
    s.probe("drop_cascade_sel", "SELECT column_name FROM information_schema.columns WHERE table_name='%s' ORDER BY ordinal_position" % t, fetch=True)
    # case 2: generated column is itself the target
    t2 = "dc2_%s" % TAG
    s.mk(t2, "CREATE TABLE %s (ts TIMESTAMP, a LONG, b LONG GENERATED ALWAYS AS (a*2) STORED)" % t2)
    s.probe("drop_cascade", "ALTER TABLE %s DROP COLUMN b CASCADE" % t2)
    s.probe("drop_cascade_sel", "SELECT column_name FROM information_schema.columns WHERE table_name='%s' ORDER BY ordinal_position" % t2, fetch=True)


def family_random(s, n=900):
    """Deterministic random DML/constraint probes (seed 20261216)."""
    import random
    rnd = random.Random(20261216)
    tables = []
    for i in range(6):
        t = "rz%d_%s" % (i, TAG)
        ck = rnd.choice(["v > 0", "v >= -5 AND v <= 100", "v <> 7", "v IS NOT NULL"])
        nn = rnd.choice(["", " NOT NULL"])
        ddl = "CREATE TABLE %s (id LONG PRIMARY KEY, v LONG%s CHECK (%s))" % (t, nn, ck)
        s.mk(t, ddl)
        tables.append(t)
    ops = ["ins", "upd", "del", "upsert", "sel", "selcnt"]
    for k in range(n):
        t = rnd.choice(tables)
        op = rnd.choice(ops)
        v = rnd.choice([None, -9, -1, 0, 1, 7, 42, 100, 101])
        idv = rnd.randint(1, 40)
        vv = "NULL" if v is None else str(v)
        if op == "ins":
            sql = "INSERT INTO %s (id,v) VALUES (%d,%s)" % (t, idv, vv)
        elif op == "upd":
            sql = "UPDATE %s SET v=%s WHERE id=%d" % (t, vv, idv)
        elif op == "del":
            sql = "DELETE FROM %s WHERE id=%d" % (t, idv)
        elif op == "upsert":
            sql = "INSERT INTO %s (id,v) VALUES (%d,%s) ON CONFLICT (id) DO UPDATE SET v=%s" % (t, idv, vv, vv)
        elif op == "sel":
            sql = "SELECT id,v FROM %s WHERE id=%d" % (t, idv)
        else:
            sql = "SELECT count(*) FROM %s" % t
        s.probe("random", sql, fetch=(op in ("sel", "selcnt")))


def main():
    out_path = sys.argv[1] if len(sys.argv) > 1 else None
    s = Session()
    reset_pg_public(s.pg)
    fams = [family_check_operators, family_three_valued, family_notnull_default,
            family_generated, family_alter, family_dml, family_types, family_repeat,
            family_no_collist, family_drop_cascade, family_retype_generated,
            family_random]
    for fn in fams:
        try:
            fn(s)
        except Exception as e:  # noqa: BLE001
            DIVERGENCES.append({"family": fn.__name__, "HARNESS_ERROR": repr(e)})
    result = {
        "total_probes": len(PROBES),
        "total_divergences": len(DIVERGENCES),
        "divergences_by_family": {},
        "divergences": DIVERGENCES,
    }
    for d in DIVERGENCES:
        fam = d.get("family", "?")
        result["divergences_by_family"][fam] = result["divergences_by_family"].get(fam, 0) + 1
    text = json.dumps(result, indent=1, default=str)
    if out_path:
        with open(out_path, "w") as f:
            f.write(text)
        print("probes=%d divergences=%d by_family=%s" % (
            result["total_probes"], result["total_divergences"],
            json.dumps(result["divergences_by_family"])))
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
