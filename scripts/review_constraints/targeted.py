"""Targeted PG18-vs-esuyo probes for table constraints and defaults.

Runs a list of independent cases; each case creates unique tables, runs the
same statements on both servers, and reports every divergence in
allow/deny, SQLSTATE, or resulting rows.

Usage: python3 targeted.py [case-substring]
"""
import json
import os
import sys
import uuid

from common import connect_pair, exec_step, norm_rows, reset_pg_public, to_pg_sql


def q(conn, sql):
    r = exec_step(conn, sql)
    if not r["ok"]:
        return r
    return {"ok": True, "rows": norm_rows(r["rows"])}


def compare_steps(name, steps, query_sqls=()):
    """steps: list of (label, sql) or SQL string; query_sqls: list of SELECT."""
    pg, es = connect_pair()
    tag = uuid.uuid4().hex[:6]
    table_map = {}
    report = {"case": name, "steps": [], "queries": []}
    for item in steps:
        if isinstance(item, tuple):
            label, sql = item
            sql = sql.format(tag=tag, **table_map)
        else:
            label, sql = item, item.format(tag=tag, **table_map)
        rp = exec_step(pg, to_pg_sql(sql))
        re_ = exec_step(es, sql)
        row = {
            "label": label,
            "sql": sql,
            "pg": {k: v for k, v in rp.items() if k != "rows"},
            "es": {k: v for k, v in re_.items() if k != "rows"},
        }
        if rp["ok"] and re_["ok"] and sql.lstrip().upper().startswith(("SELECT", "WITH")):
            prow = norm_rows(rp.get("rows", []))
            erow = norm_rows(re_.get("rows", []))
            row["pg"]["rows"] = prow
            row["es"]["rows"] = erow
            # ignore wall-clock now() timestamp differences when explicitly labelled
            if prow != erow and "ignore_ts" not in label:
                row["DIVERGE"] = "rows"
        # compare logical outcome
        if rp["ok"] != re_["ok"]:
            row["DIVERGE"] = "allow/deny"
        elif not rp["ok"]:
            if rp.get("sqlstate") != re_.get("sqlstate"):
                row["DIVERGE"] = "sqlstate"
        report["steps"].append(row)
    for label, sql in query_sqls:
        sql = sql.format(tag=tag, **table_map)
        rp = q(pg, to_pg_sql(sql))
        re_ = q(es, sql)
        row = {"label": label, "sql": sql}
        if rp.get("ok") != re_.get("ok"):
            row["DIVERGE"] = "query-allow/deny"
            row["pg"] = rp
            row["es"] = re_
        elif rp.get("ok") and rp["rows"] != re_["rows"]:
            row["DIVERGE"] = "query-rows"
            row["pg"] = rp["rows"]
            row["es"] = re_["rows"]
        else:
            row["same"] = True
        report["queries"].append(row)
    return report


CASES = {}


def case(fn):
    CASES[fn.__name__] = fn
    return fn


@case
def catalog_rich():
    t = "cr_{tag}"
    pre = [
        ("create", f"CREATE TABLE {t} ("
                   "id LONG PRIMARY KEY, a LONG NOT NULL, "
                   "b LONG DEFAULT 5, c TIMESTAMP DEFAULT now(), "
                   "d LONG GENERATED ALWAYS AS (a * 2) STORED, "
                   "CONSTRAINT pos CHECK (a > 0))"),
        ("insert", f"INSERT INTO {t} (id, a) VALUES (1, 3)"),
    ]
    qs = [
        ("info.columns", f"SELECT column_name, is_nullable, column_default, "
                         f"is_generated, generation_expression, is_updatable "
                         f"FROM information_schema.columns WHERE table_name='{t}' ORDER BY ordinal_position"),
        ("info.table_constraints", f"SELECT constraint_name, constraint_type FROM information_schema.table_constraints "
                                   f"WHERE table_name='{t}' ORDER BY constraint_name, constraint_type"),
        ("info.check_constraints", f"SELECT constraint_name, check_clause FROM information_schema.check_constraints "
                                   f"WHERE constraint_name IN (SELECT constraint_name FROM information_schema.table_constraints WHERE table_name='{t}') ORDER BY constraint_name"),
        ("info.key_column_usage", f"SELECT constraint_name, column_name, ordinal_position FROM information_schema.key_column_usage "
                                  f"WHERE table_name='{t}' ORDER BY constraint_name, ordinal_position"),
        ("pg_constraint", f"SELECT conname, contype, convalidated, connoinherit, conkey::text "
                          f"FROM pg_constraint WHERE conrelid = (SELECT oid FROM pg_class WHERE relname='{t}') "
                          f"ORDER BY conname"),
        ("pg_constraint_def", f"SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
                              f"WHERE conrelid = (SELECT oid FROM pg_class WHERE relname='{t}') ORDER BY conname"),
        ("pg_attrdef", f"SELECT a.attname, pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d "
                       f"JOIN pg_attribute a ON a.attrelid=d.adrelid AND a.attnum=d.adnum "
                       f"WHERE d.adrelid = (SELECT oid FROM pg_class WHERE relname='{t}') ORDER BY a.attnum"),
        ("pg_attribute", f"SELECT attname, attnotnull, attgenerated, atthasdef, attmissingval "
                         f"FROM pg_attribute WHERE attrelid=(SELECT oid FROM pg_class WHERE relname='{t}') "
                         f"ORDER BY attnum"),
        ("pg_class_relchecks", f"SELECT relchecks FROM pg_class WHERE relname='{t}'"),
        ("select_rows ignore_ts", f"SELECT id, a, b, d FROM {t} ORDER BY id"),
    ]
    return compare_steps("catalog_rich", pre, qs)


@case
def add_column_volatile_not_null():
    t = "av_{tag}"
    steps = [
        f"CREATE TABLE {t} (ts TIMESTAMP, id LONG)",
        f"INSERT INTO {t} VALUES ('2020-01-01 00:00:00', 1), ('2020-01-02 00:00:00', 2)",
        ("add_volatile_nn", f"ALTER TABLE {t} ADD COLUMN c TIMESTAMP NOT NULL DEFAULT now()"),
        ("select", f"SELECT id, c IS NULL FROM {t} ORDER BY id"),
        ("insert_omit", f"INSERT INTO {t} (ts, id) VALUES ('2020-01-03 00:00:00', 3)"),
        ("select2", f"SELECT id, c IS NULL FROM {t} ORDER BY id"),
        ("add_volatile_long", f"ALTER TABLE {t} ADD COLUMN r LONG DEFAULT random()"),
        ("insert_omit2", f"INSERT INTO {t} (ts, id) VALUES ('2020-01-04 00:00:00', 4)"),
        ("select3", f"SELECT id, r IS NULL FROM {t} ORDER BY id"),
    ]
    return compare_steps("add_column_volatile_not_null", steps, [])


@case
def add_column_check_new_col():
    t = "ac_{tag}"
    steps = [
        f"CREATE TABLE {t} (id LONG)",
        f"INSERT INTO {t} VALUES (1), (2)",
        ("add_check_new", f"ALTER TABLE {t} ADD COLUMN c LONG DEFAULT 5 CHECK (c > 0)"),
        ("select", f"SELECT id, c FROM {t} ORDER BY id"),
        ("insert_omit", f"INSERT INTO {t} (id) VALUES (3)"),
        ("insert_bad", f"INSERT INTO {t} (id, c) VALUES (4, -1)"),
    ]
    return compare_steps("add_column_check_new_col", steps, [])


@case
def drop_column_generated_cascade():
    t = "dg_{tag}"
    steps = [
        f"CREATE TABLE {t} (a LONG, b LONG GENERATED ALWAYS AS (a * 2) STORED)",
        f"INSERT INTO {t} (a) VALUES (3)",
        ("drop_no_cascade", f"ALTER TABLE {t} DROP COLUMN a"),
        ("select_before", f"SELECT * FROM {t}"),
        ("drop_cascade", f"ALTER TABLE {t} DROP COLUMN a CASCADE"),
        ("cols_after", f"SELECT column_name FROM information_schema.columns WHERE table_name='{t}' ORDER BY ordinal_position"),
        ("insert_more", f"INSERT INTO {t} (a, b) VALUES (5, 10)"),
        ("select_after", f"SELECT * FROM {t} ORDER BY 1"),
    ]
    return compare_steps("drop_column_generated_cascade", steps, [])


@case
def generated_chain_and_volatile():
    t = "gc_{tag}"
    steps = [
        ("ref_earlier_gen", f"CREATE TABLE {t}_1 (a LONG, b LONG GENERATED ALWAYS AS (a * 2) STORED, "
                            f"c LONG GENERATED ALWAYS AS (b + 1) STORED)"),
        ("ref_forward_gen", f"CREATE TABLE {t}_2 (a LONG GENERATED ALWAYS AS (b + 1) STORED, b LONG)"),
        ("volatile_gen", f"CREATE TABLE {t}_3 (a LONG, b TIMESTAMP GENERATED ALWAYS AS (now()) STORED)"),
        ("gen_expr_default", f"CREATE TABLE {t}_4 (a LONG DEFAULT 1, b LONG GENERATED ALWAYS AS (a) STORED)"),
        ("insert_chain", f"INSERT INTO {t}_1 (a) VALUES (2)"),
        ("select_chain", f"SELECT * FROM {t}_1"),
    ]
    return compare_steps("generated_chain_and_volatile", steps, [])


@case
def check_expr_restrictions():
    t = "cx_{tag}"
    steps = [
        ("volatile_now", f"CREATE TABLE {t}_1 (a TIMESTAMP CHECK (a < now()))"),
        ("volatile_random", f"CREATE TABLE {t}_2 (a LONG CHECK (random() >= 0))"),
        ("subquery", f"CREATE TABLE {t}_3 (a LONG CHECK (a IN (SELECT 1)))"),
        ("aggregate", f"CREATE TABLE {t}_4 (a LONG CHECK (count(a) > 0))"),
        ("non_bool", f"CREATE TABLE {t}_5 (a LONG CHECK (a))"),
        ("null_check", f"CREATE TABLE {t}_6 (a LONG CHECK (NULL))"),
        ("const_false", f"CREATE TABLE {t}_7 (a LONG CHECK (false))"),
    ]
    return compare_steps("check_expr_restrictions", steps, [])


@case
def default_naming_collisions():
    t = "dn_{tag}"
    steps = [
        f"CREATE TABLE {t} (a LONG CHECK (a > 0), CHECK (a < 10), CHECK (a <> 5))",
        f"SELECT conname FROM pg_constraint WHERE conrelid=(SELECT oid FROM pg_class WHERE relname='{t}') ORDER BY conname",
        f"CREATE TABLE {t}_2 (a LONG PRIMARY KEY, CHECK (a > 0))",
        f"ALTER TABLE {t}_2 ADD CONSTRAINT {t}_2_pkey CHECK (a < 100)",
        ("info_tc", f"SELECT constraint_name, constraint_type FROM information_schema.table_constraints WHERE table_name='{t}' ORDER BY constraint_name"),
    ]
    return compare_steps("default_naming_collisions", steps, [])


@case
def upsert_proposed_invalid():
    t = "up_{tag}"
    steps = [
        f"CREATE TABLE {t} (k LONG PRIMARY KEY, v LONG CHECK (v > 0))",
        f"INSERT INTO {t} VALUES (1, 5)",
        ("upsert_conflict_update", f"INSERT INTO {t} VALUES (1, -5) ON CONFLICT (k) DO UPDATE SET v = 7"),
        ("select1", f"SELECT * FROM {t} ORDER BY k"),
        ("upsert_conflict_nothing", f"INSERT INTO {t} VALUES (1, -6) ON CONFLICT (k) DO NOTHING"),
        ("select2", f"SELECT * FROM {t} ORDER BY k"),
        ("upsert_update_bad", f"INSERT INTO {t} VALUES (1, 6) ON CONFLICT (k) DO UPDATE SET v = -1"),
        ("select3", f"SELECT * FROM {t} ORDER BY k"),
        ("upsert_new_bad", f"INSERT INTO {t} VALUES (2, -2) ON CONFLICT (k) DO UPDATE SET v = 9"),
        ("insert_gen", f"CREATE TABLE {t}_g (k LONG PRIMARY KEY, a LONG, b LONG GENERATED ALWAYS AS (a * 2) STORED)"),
        f"INSERT INTO {t}_g (k, a) VALUES (1, 3)",
        f"INSERT INTO {t}_g (k, a, b) VALUES (2, 4, DEFAULT) ON CONFLICT (k) DO UPDATE SET a = 5",
        f"INSERT INTO {t}_g (k, a) VALUES (1, 6) ON CONFLICT (k) DO UPDATE SET a = 7",
        ("select_gen", f"SELECT * FROM {t}_g ORDER BY k"),
    ]
    return compare_steps("upsert_proposed_invalid", steps, [])


@case
def explicit_tx_and_savepoints():
    t = "tx_{tag}"
    steps = [
        f"CREATE TABLE {t} (id LONG NOT NULL, v LONG CHECK (v > 0))",
        ("begin", "BEGIN"),
        f"INSERT INTO {t} VALUES (1, 10)",
        ("savepoint", "SAVEPOINT s1"),
        ("bad_insert", f"INSERT INTO {t} VALUES (2, -1)"),
        ("rollback_to", "ROLLBACK TO SAVEPOINT s1"),
        f"INSERT INTO {t} VALUES (3, 30)",
        ("commit", "COMMIT"),
        ("select", f"SELECT * FROM {t} ORDER BY id"),
    ]
    return compare_steps("explicit_tx_and_savepoints", steps, [])


@case
def copy_explicit_tx_invalid():
    # COPY cannot be sent via simple execute() in psycopg; this case only
    # checks CREATE + explicit tx path structure; real COPY probes are in
    # copy_probes.py.
    t = "cp_{tag}"
    steps = [
        f"CREATE TABLE {t} (v LONG CHECK (v > 0))",
    ]
    return compare_steps("copy_explicit_tx_invalid", steps, [])


@case
def alter_type_constrained():
    t = "at_{tag}"
    steps = [
        f"CREATE TABLE {t} (a LONG CHECK (a > 0), b LONG DEFAULT 7, c TIMESTAMP DEFAULT now())",
        f"INSERT INTO {t} (a) VALUES (3)",
        ("retype_a", f"ALTER TABLE {t} ALTER COLUMN a SET DATA TYPE FLOAT"),
        ("select1", f"SELECT * FROM {t}"),
        ("insert_after", f"INSERT INTO {t} (a) VALUES (4.5)"),
        ("retype_b", f"ALTER TABLE {t} ALTER COLUMN b SET DATA TYPE TEXT"),
        ("insert_b", f"INSERT INTO {t} (a) VALUES (6)"),
        ("select2", f"SELECT * FROM {t} ORDER BY a"),
        ("insert_bad", f"INSERT INTO {t} (a) VALUES (-1)"),
    ]
    return compare_steps("alter_type_constrained", steps, [])


@case
def rename_column_expr_updates():
    t = "rn_{tag}"
    steps = [
        f"CREATE TABLE {t} (a LONG CHECK (a > 0), b LONG, g LONG GENERATED ALWAYS AS (a + b) STORED)",
        f"INSERT INTO {t} (a, b) VALUES (2, 3)",
        ("rename", f"ALTER TABLE {t} RENAME COLUMN a TO x"),
        ("select", f"SELECT x, b, g FROM {t}"),
        ("insert_ok", f"INSERT INTO {t} (x, b) VALUES (4, 5)"),
        ("insert_bad", f"INSERT INTO {t} (x, b) VALUES (-2, 5)"),
        ("rename_table", f"ALTER TABLE {t} RENAME TO {t}_r"),
        ("insert_after_rename", f"INSERT INTO {t}_r (x, b) VALUES (6, 7)"),
        ("select_after", f"SELECT * FROM {t}_r ORDER BY x"),
    ]
    return compare_steps("rename_column_expr_updates", steps, [])


@case
def types_boundaries():
    t = "tb_{tag}"
    steps = [
        f"CREATE TABLE {t} (id LONG, r REAL CHECK (r > 0), f DOUBLE PRECISION CHECK (f > 0), "
        f"s TEXT CHECK (length(s) > 0), n NUMERIC(10,2), ts TIMESTAMP CHECK (ts > '2000-01-01 00:00:00'))",
        ("nan_f", f"INSERT INTO {t} VALUES (1, NULL, 'NaN', 'a', 1, '2020-01-01 00:00:00')"),
        ("nan_r", f"INSERT INTO {t} VALUES (2, 'NaN', NULL, 'a', 1, '2020-01-01 00:00:00')"),
        ("inf_f", f"INSERT INTO {t} VALUES (3, NULL, 'Infinity', 'a', 1, '2020-01-01 00:00:00')"),
        ("inf_r", f"INSERT INTO {t} VALUES (4, 'Infinity', NULL, 'a', 1, '2020-01-01 00:00:00')"),
        ("negzero_f", f"INSERT INTO {t} VALUES (5, NULL, -0.0, 'a', 1, '2020-01-01 00:00:00')"),
        ("empty_s", f"INSERT INTO {t} VALUES (6, NULL, 1.0, '', 1, '2020-01-01 00:00:00')"),
        ("unicode_s", f"INSERT INTO {t} VALUES (7, NULL, 1.0, 'héllo→😀', 1, '2020-01-01 00:00:00')"),
        ("num_overflow", f"INSERT INTO {t} VALUES (8, NULL, 1.0, 'a', 123456789.12, '2020-01-01 00:00:00')"),
        ("dual_nan_notnull", f"CREATE TABLE {t}_2 (x DOUBLE PRECISION NOT NULL, y REAL NOT NULL)"),
        ("ins_nan_nn", f"INSERT INTO {t}_2 VALUES ('NaN', 'NaN')"),
        ("ins_inf_nn", f"INSERT INTO {t}_2 VALUES ('Infinity', 'Infinity')"),
        ("select_nn", f"SELECT x::text, y::text FROM {t}_2 ORDER BY 1"),
        ("select", f"SELECT id, r::text, f::text, s, n, ts::text FROM {t} ORDER BY id"),
    ]
    return compare_steps("types_boundaries", steps, [])


@case
def alter_add_constraint_validation_errors():
    t = "al_{tag}"
    steps = [
        f"CREATE TABLE {t} (id LONG, v LONG)",
        f"INSERT INTO {t} VALUES (1, -1), (2, NULL)",
        ("add_check", f"ALTER TABLE {t} ADD CONSTRAINT cpos CHECK (v > 0)"),
        ("add_check_if_exists_dup", f"ALTER TABLE {t} ADD CONSTRAINT cpos CHECK (v IS NOT NULL)"),
        ("drop_missing", f"ALTER TABLE {t} DROP CONSTRAINT nope"),
        ("drop_missing_if", f"ALTER TABLE {t} DROP CONSTRAINT IF EXISTS nope"),
        ("set_nn", f"ALTER TABLE {t} ALTER COLUMN v SET NOT NULL"),
        ("update_fix", f"UPDATE {t} SET v = 1"),
        ("add_check_ok", f"ALTER TABLE {t} ADD CONSTRAINT cpos CHECK (v > 0)"),
        ("set_nn_ok", f"ALTER TABLE {t} ALTER COLUMN v SET NOT NULL"),
        ("drop_nn", f"ALTER TABLE {t} ALTER COLUMN v DROP NOT NULL"),
        ("insert_null_after_drop", f"INSERT INTO {t} VALUES (3, NULL)"),
        ("select", f"SELECT * FROM {t} ORDER BY id"),
    ]
    return compare_steps("alter_add_constraint_validation_errors", steps, [])


@case
def rename_table_enforcement():
    t = "rt_{tag}"
    steps = [
        f"CREATE TABLE {t} (ts TIMESTAMP, id LONG NOT NULL, a LONG CHECK (a > 0), "
        f"g LONG GENERATED ALWAYS AS (a * 2) STORED)",
        f"INSERT INTO {t} (ts, id, a) VALUES ('2020-01-01 00:00:00', 1, 3)",
        ("rename", f"ALTER TABLE {t} RENAME TO {t}_r"),
        ("insert_bad_check", f"INSERT INTO {t}_r (ts, id, a) VALUES ('2020-01-02 00:00:00', 2, -1)"),
        ("insert_null_id", f"INSERT INTO {t}_r (ts, id, a) VALUES ('2020-01-02 00:00:00', NULL, 2)"),
        ("insert_ok_gen", f"INSERT INTO {t}_r (ts, id, a) VALUES ('2020-01-03 00:00:00', 3, 4)"),
        ("select", f"SELECT id, a, g FROM {t}_r ORDER BY id"),
    ]
    return compare_steps("rename_table_enforcement", steps, [])


@case
def update_generated_default():
    t = "ug_{tag}"
    steps = [
        f"CREATE TABLE {t} (ts TIMESTAMP, a LONG, g LONG GENERATED ALWAYS AS (a * 2) STORED)",
        f"INSERT INTO {t} (ts, a) VALUES ('2020-01-01 00:00:00', 3), ('2020-01-01 00:00:00', 4)",
        ("update_default", f"UPDATE {t} SET g = DEFAULT"),
        ("select", f"SELECT a, g FROM {t} ORDER BY a"),
        ("update_src", f"UPDATE {t} SET a = a + 1"),
        ("select2", f"SELECT a, g FROM {t} ORDER BY a"),
    ]
    return compare_steps("update_generated_default", steps, [])


@case
def check_constraints_rows_direct():
    t = "cc_{tag}"
    steps = [
        f"CREATE TABLE {t} (ts TIMESTAMP, id LONG PRIMARY KEY, a LONG, CONSTRAINT c1 CHECK (a > 0), "
        f"CONSTRAINT c2 CHECK (a < 100))",
        ("cc_rows", f"SELECT constraint_name, check_clause FROM information_schema.check_constraints "
                    f"WHERE constraint_name IN ('c1', 'c2') ORDER BY constraint_name"),
        ("tc_rows", f"SELECT constraint_name, constraint_type FROM information_schema.table_constraints "
                    f"WHERE table_name='{t}' ORDER BY constraint_name"),
        ("pkc_rows", f"SELECT conname, contype, pg_get_constraintdef(oid) FROM pg_constraint "
                     f"WHERE conrelid=(SELECT oid FROM pg_class WHERE relname='{t}') ORDER BY conname"),
        ("attrdef_raw", f"SELECT oid, adnum, adbin FROM pg_attrdef WHERE adrelid="
                        f"(SELECT oid FROM pg_class WHERE relname='{t}') ORDER BY adnum"),
    ]
    return compare_steps("check_constraints_rows_direct", steps, [])


@case
def add_column_not_null_const_default():
    t = "an_{tag}"
    steps = [
        f"CREATE TABLE {t} (ts TIMESTAMP, id LONG)",
        f"INSERT INTO {t} VALUES ('2020-01-01 00:00:00', 1), ('2020-01-02 00:00:00', 2)",
        ("add_nn_default", f"ALTER TABLE {t} ADD COLUMN c LONG NOT NULL DEFAULT 7"),
        ("select", f"SELECT id, c FROM {t} ORDER BY id"),
        ("insert_omit", f"INSERT INTO {t} (ts, id) VALUES ('2020-01-03 00:00:00', 3)"),
        ("insert_null", f"INSERT INTO {t} (ts, id, c) VALUES ('2020-01-04 00:00:00', 4, NULL)"),
        ("select2", f"SELECT id, c FROM {t} ORDER BY id"),
    ]
    return compare_steps("add_column_not_null_const_default", steps, [])


@case
def add_column_check_empty_table():
    t = "ae_{tag}"
    steps = [
        f"CREATE TABLE {t} (ts TIMESTAMP, id LONG)",
        ("add_check_empty", f"ALTER TABLE {t} ADD COLUMN c LONG DEFAULT 5 CHECK (c > 0)"),
        ("insert", f"INSERT INTO {t} (ts, id) VALUES ('2020-01-01 00:00:00', 1)"),
        ("select", f"SELECT id, c FROM {t}"),
    ]
    return compare_steps("add_column_check_empty_table", steps, [])


def main():
    filt = sys.argv[1] if len(sys.argv) > 1 else ""
    pg, es = connect_pair()
    reset_pg_public(pg)
    out = []
    for name, fn in CASES.items():
        if filt and filt not in name:
            continue
        rep = fn()
        out.append(rep)
    print(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    main()
