"""COPY / INSERT / UPDATE enforcement-path probes (PG18 vs esuyo)."""
import json
import os
import sys
import uuid

import psycopg

from common import connect_pair, env_ports, exec_step, norm_rows, reset_pg_public, to_pg_sql


def detail(r):
    return {k: v for k, v in r.items() if k != "rows"}


def do_copy(conn, sql, data, fmt=None):
    try:
        with conn.cursor() as cur:
            with cur.copy(sql) as cp:
                cp.write(data)
        return {"ok": True}
    except Exception as e:  # noqa: BLE001
        return {
            "ok": False,
            "sqlstate": getattr(e, "sqlstate", None),
            "message": str(e).splitlines()[0] if str(e) else repr(e),
        }


def compare_case(name, setup, action, queries):
    """setup: list of SQL; action: callable(conn, tag) -> dict of step results;
    queries: list of (label, sql) using .format(t=t)"""
    pg, es = connect_pair()
    tag = uuid.uuid4().hex[:6]
    t = f"{name}_{tag}"
    out = {"case": name, "t": t, "setup": [], "action": {}, "queries": []}
    for sql in setup:
        sql = sql.format(t=t)
        rp = exec_step(pg, to_pg_sql(sql))
        re_ = exec_step(es, sql)
        out["setup"].append({"sql": sql, "pg": detail(rp), "es": detail(re_)})
    if action:
        out["action"] = action(pg, es, t)
    for label, sql in queries:
        sql = sql.format(t=t)
        rp = exec_step(pg, to_pg_sql(sql))
        re_ = exec_step(es, sql)
        row = {"label": label, "sql": sql, "pg": detail(rp), "es": detail(re_)}
        if rp["ok"] != re_["ok"]:
            row["DIVERGE"] = "allow/deny"
        elif rp["ok"]:
            a, b = norm_rows(rp.get("rows", [])), norm_rows(re_.get("rows", []))
            row["pg"]["rows"], row["es"]["rows"] = a, b
            if a != b:
                row["DIVERGE"] = "rows"
        elif rp.get("sqlstate") != re_.get("sqlstate"):
            row["DIVERGE"] = "sqlstate"
        out["queries"].append(row)
    return out


CASES = []


def case(fn):
    CASES.append(fn)
    return fn


@case
def copy_text_partial_failure():
    t_holder = {}

    def action(pg, es, t):
        data = "2020-01-01 00:00:00\t1\t10\n2020-01-01 00:00:00\t2\t20\n2020-01-01 00:00:00\t3\t-1\n"
        sql = f"COPY {t} (ts, id, v) FROM STDIN"
        rp = do_copy(pg, sql, data)
        re_ = do_copy(es, sql, data)
        return {"copy": {"pg": rp, "es": re_}}

    return compare_case(
        "ctext",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, id LONG NOT NULL, v LONG CHECK (v > 0))"],
        action,
        [("rows", f"SELECT id, v FROM {{t}} ORDER BY id")],
    )


@case
def copy_large_partial_failure():
    def action(pg, es, t):
        n = 100_005
        lines = "".join(f"2020-01-01 00:00:00\t{i}\t1\n" for i in range(n - 1))
        lines += f"2020-01-01 00:00:00\t{n}\t-1\n"
        sql = f"COPY {t} (ts, id, v) FROM STDIN"
        rp = do_copy(pg, sql, lines)
        re_ = do_copy(es, sql, lines)
        return {"copy": {"pg": rp, "es": re_}}

    return compare_case(
        "clarge",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, id LONG NOT NULL, v LONG CHECK (v > 0))"],
        action,
        [("count", f"SELECT count(*) FROM {{t}}")],
    )


@case
def copy_csv_nulls():
    def action(pg, es, t):
        data = ('2020-01-01 00:00:00,a,1\n2020-01-01 00:00:00,"",2\n'
                '2020-01-01 00:00:00,,3\n2020-01-01 00:00:00,"x,y",4\n'
                '2020-01-01 00:00:00,"quote""q",5\n')
        sql = f"COPY {t} (ts, s, v) FROM STDIN WITH (FORMAT CSV)"
        rp = do_copy(pg, sql, data)
        re_ = do_copy(es, sql, data)
        return {"copy": {"pg": rp, "es": re_}}

    return compare_case(
        "ccsv",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, s TEXT, v LONG)"],
        action,
        [("rows", f"SELECT v, s IS NULL, s FROM {{t}} ORDER BY v")],
    )


@case
def copy_csv_notnull_partial():
    def action(pg, es, t):
        data = '2020-01-01 00:00:00,a,1\n2020-01-01 00:00:00,,2\n2020-01-01 00:00:00,b,3\n'
        sql = f"COPY {t} (ts, s, v) FROM STDIN WITH (FORMAT CSV)"
        rp = do_copy(pg, sql, data)
        re_ = do_copy(es, sql, data)
        return {"copy": {"pg": rp, "es": re_}}

    return compare_case(
        "ccsvnn",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, s TEXT NOT NULL, v LONG)"],
        action,
        [("count", f"SELECT count(*) FROM {{t}}")],
    )


@case
def copy_defaults_and_generated():
    def action(pg, es, t):
        sql = f"COPY {t} (ts) FROM STDIN"
        data = "2020-01-01 00:00:00\n2020-01-02 00:00:00\n"
        return {
            "copy": {"pg": do_copy(pg, sql, data), "es": do_copy(es, sql, data)},
        }

    return compare_case(
        "cdef",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, a LONG DEFAULT 5, "
         f"g LONG GENERATED ALWAYS AS (a * 2) STORED, d TIMESTAMP DEFAULT now())"],
        action,
        [("rows", f"SELECT ts, a, g, d IS NOT NULL FROM {{t}} ORDER BY ts")],
    )


@case
def copy_generated_explicit_column():
    def action(pg, es, t):
        sql = f"COPY {t} (ts, a, g) FROM STDIN"
        data = "2020-01-01 00:00:00\t3\t6\n"
        return {"copy": {"pg": do_copy(pg, sql, data), "es": do_copy(es, sql, data)}}

    return compare_case(
        "cgen",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, a LONG, "
         f"g LONG GENERATED ALWAYS AS (a * 2) STORED)"],
        action,
        [("rows", f"SELECT ts, a, g FROM {{t}}")],
    )


@case
def copy_text_nulls():
    def action(pg, es, t):
        sql = f"COPY {t} (ts, s, v) FROM STDIN"
        data = "2020-01-01 00:00:00\ta\t1\n2020-01-01 00:00:00\t\\N\t2\n2020-01-01 00:00:00\t\t3\n"
        return {"copy": {"pg": do_copy(pg, sql, data), "es": do_copy(es, sql, data)}}

    return compare_case(
        "ctnull",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, s TEXT, v LONG)"],
        action,
        [("rows", f"SELECT v, s IS NULL, s FROM {{t}} ORDER BY v")],
    )


@case
def insert_paths():
    def action(pg, es, t):
        res = {}
        steps = [
            ("insert_params", f"INSERT INTO {t} (ts, id, a) VALUES ('2020-01-01 00:00:00', %s, %s)",
             [(1, 3), (2, -1)]),
            ("insert_default", f"INSERT INTO {t} (ts, id) VALUES ('2020-01-02 00:00:00', 3)", None),
            ("insert_multigen", f"INSERT INTO {t} (ts, id, a, g) VALUES ('2020-01-03 00:00:00', 4, 2, DEFAULT), "
                                f"('2020-01-03 00:00:00', 5, 5, DEFAULT)", None),
            ("insert_multigen_bad", f"INSERT INTO {t} (ts, id, a, g) VALUES "
                                    f"('2020-01-03 00:00:00', 6, 2, 4)", None),
            ("default_values", f"INSERT INTO {t} DEFAULT VALUES", None),
            ("update_gen_src", f"UPDATE {t} SET a = 7 WHERE id = 1", None),
            ("update_gen_set_default", f"UPDATE {t} SET g = DEFAULT WHERE id = 1", None),
            ("update_gen_explicit", f"UPDATE {t} SET g = 100 WHERE id = 1", None),
            ("update_check_bad", f"UPDATE {t} SET a = -2 WHERE id = 1", None),
            ("update_nn_bad", f"UPDATE {t} SET id = NULL WHERE id = 1", None),
            ("insert_select_bad", f"INSERT INTO {t} (ts, id, a) SELECT ts, id + 10, -1 FROM {t} WHERE id = 1",
             None),
            ("insert_select_ok", f"INSERT INTO {t} (ts, id, a) SELECT ts, id + 20, a FROM {t} WHERE id = 1",
             None),
            ("delete_reinsert", f"DELETE FROM {t} WHERE id = 4", None),
            ("reinsert", f"INSERT INTO {t} (ts, id, a) VALUES ('2020-01-04 00:00:00', 4, 9)", None),
        ]
        for label, sql, params in steps:
            if params is None:
                rp = exec_step(pg, to_pg_sql(sql))
                re_ = exec_step(es, sql)
                res[label] = {"pg": detail(rp), "es": detail(re_)}
            else:
                pgres, esperes = [], []
                for p in params:
                    rp = exec_step(pg, to_pg_sql(sql), p)
                    re_ = exec_step(es, sql, p)
                    pgres.append(detail(rp))
                    esperes.append(detail(re_))
                res[label] = {"pg": pgres, "es": esperes}
        return res

    return compare_case(
        "ins",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, id LONG NOT NULL, a LONG DEFAULT 2 CHECK (a > 0), "
         f"g LONG GENERATED ALWAYS AS (a * 2) STORED, d TIMESTAMP DEFAULT now())"],
        action,
        [("rows ignore_ts", f"SELECT id, a, g FROM {{t}} ORDER BY id")],
    )


def exec_step_placeholder():
    return None


@case
def default_values_no_ts():
    def action(pg, es, t):
        rp = exec_step(pg, f"INSERT INTO {t} DEFAULT VALUES")
        re_ = exec_step(es, f"INSERT INTO {t} DEFAULT VALUES")
        return {"insert": {"pg": detail(rp), "es": detail(re_)}}

    return compare_case(
        "dvals",
        [f"CREATE TABLE {{t}} (a LONG DEFAULT 5, g LONG GENERATED ALWAYS AS (a * 2) STORED)"],
        action,
        [("rows", f"SELECT a, g FROM {{t}}")],
    )


@case
def keyed_upsert_generated():
    def action(pg, es, t):
        res = {}
        steps = [
            ("insert1", f"INSERT INTO {t} (ts, k, a) VALUES ('2020-01-01 00:00:00', 1, 3)"),
            ("upsert_new", f"INSERT INTO {t} (ts, k, a) VALUES ('2020-01-02 00:00:00', 2, 4) "
                           f"ON CONFLICT (k) DO UPDATE SET a = 5"),
            ("upsert_old", f"INSERT INTO {t} (ts, k, a) VALUES ('2020-01-02 00:00:00', 1, 9) "
                           f"ON CONFLICT (k) DO UPDATE SET a = 7"),
            ("upsert_new_bad", f"INSERT INTO {t} (ts, k, a) VALUES ('2020-01-03 00:00:00', 3, -1) "
                               f"ON CONFLICT (k) DO UPDATE SET a = 5"),
            ("upsert_upd_bad", f"INSERT INTO {t} (ts, k, a) VALUES ('2020-01-03 00:00:00', 1, 2) "
                               f"ON CONFLICT (k) DO UPDATE SET a = -1"),
            ("upsert_nothing", f"INSERT INTO {t} (ts, k, a) VALUES ('2020-01-04 00:00:00', 1, 2) "
                               f"ON CONFLICT (k) DO NOTHING"),
        ]
        for label, sql in steps:
            rp = exec_step(pg, to_pg_sql(sql))
            re_ = exec_step(es, sql)
            res[label] = {"pg": detail(rp), "es": detail(re_)}
        return res

    return compare_case(
        "ups",
        [f"CREATE TABLE {{t}} (ts TIMESTAMP, k LONG PRIMARY KEY, a LONG CHECK (a > 0), "
         f"g LONG GENERATED ALWAYS AS (a * 2) STORED)"],
        action,
        [("rows", f"SELECT k, a, g FROM {{t}} ORDER BY k")],
    )


@case
def explicit_tx_copy_bypass():
    pg_port, es_port = env_ports()
    pg = psycopg.connect(host="127.0.0.1", port=pg_port, user="postgres",
                         dbname="postgres", autocommit=True)
    es = psycopg.connect(host="127.0.0.1", port=es_port, user="esuyo",
                         dbname="esuyo", autocommit=True)
    tag = uuid.uuid4().hex[:6]
    t = f"ctx_{tag}"
    out = {"case": "explicit_tx_copy_bypass", "t": t, "steps": []}
    for sql in [f"CREATE TABLE {t} (ts TIMESTAMP, id LONG NOT NULL, v LONG CHECK (v > 0))"]:
        exec_step(pg, to_pg_sql(sql))
        exec_step(es, sql)
    # Fresh non-autocommit connections: implicit BEGIN; COPY; COMMIT.
    pgp, esp = env_ports()
    pg2 = psycopg.connect(host="127.0.0.1", port=pgp, user="postgres", dbname="postgres")
    es2 = psycopg.connect(host="127.0.0.1", port=esp, user="esuyo", dbname="esuyo")
    data = "2020-01-01 00:00:00\t1\t10\n2020-01-01 00:00:00\t2\t-1\n2020-01-01 00:00:00\t3\t30\n"
    sql = f"COPY {t} (ts, id, v) FROM STDIN"
    rp = do_copy(pg2, sql, data)
    re_ = do_copy(es2, sql, data)
    out["copy_in_tx"] = {"pg": rp, "es": re_}
    # Try committing whatever the copy left behind.
    try:
        pg2.commit()
        out["commit_pg"] = {"ok": True}
    except Exception as e:  # noqa: BLE001
        out["commit_pg"] = {"ok": False, "sqlstate": getattr(e, "sqlstate", None), "message": str(e)}
        try:
            pg2.rollback()
        except Exception:
            pass
    try:
        es2.commit()
        out["commit_es"] = {"ok": True}
    except Exception as e:  # noqa: BLE001
        out["commit_es"] = {"ok": False, "sqlstate": getattr(e, "sqlstate", None), "message": str(e)}
        try:
            es2.rollback()
        except Exception:
            pass
    out["rows_pg"] = exec_step(pg, f"SELECT id, v FROM {t} ORDER BY id")
    out["rows_es"] = exec_step(es, f"SELECT id, v FROM {t} ORDER BY id")
    pg2.close()
    es2.close()
    pg.close()
    es.close()
    return out


@case
def explicit_tx_copy_savepoint():
    pg_port, es_port = env_ports()
    pg = psycopg.connect(host="127.0.0.1", port=pg_port, user="postgres",
                         dbname="postgres", autocommit=True)
    es = psycopg.connect(host="127.0.0.1", port=es_port, user="esuyo",
                         dbname="esuyo", autocommit=True)
    tag = uuid.uuid4().hex[:6]
    t = f"sp_{tag}"
    out = {"case": "explicit_tx_copy_savepoint", "t": t, "steps": []}
    exec_step(pg, f"CREATE TABLE {t} (ts TIMESTAMP, id BIGINT, v BIGINT CHECK (v > 0))")
    exec_step(es, f"CREATE TABLE {t} (ts TIMESTAMP, id LONG, v LONG CHECK (v > 0))")
    pgp, esp = env_ports()
    pg2 = psycopg.connect(host="127.0.0.1", port=pgp, user="postgres", dbname="postgres")
    es2 = psycopg.connect(host="127.0.0.1", port=esp, user="esuyo", dbname="esuyo")
    sql = f"COPY {t} (ts, id, v) FROM STDIN"
    data = "2020-01-01 00:00:00\t1\t10\n2020-01-01 00:00:00\t2\t-1\n"

    def run(conn):
        steps = []
        try:
            with conn.cursor() as c:
                c.execute("SAVEPOINT s1")
            steps.append("savepoint")
        except Exception as e:
            steps.append(f"savepoint_err:{getattr(e, 'sqlstate', None)}")
        r = do_copy(conn, sql, data)
        steps.append(r)
        try:
            with conn.cursor() as c:
                c.execute("ROLLBACK TO SAVEPOINT s1")
            steps.append("rollback_to_ok")
        except Exception as e:
            steps.append(f"rollback_err:{getattr(e, 'sqlstate', None)}:{str(e)[:60]}")
        return steps

    out["pg"] = run(pg2)
    out["es"] = run(es2)
    for name, conn in (("pg", pg2), ("es", es2)):
        try:
            conn.rollback()
        except Exception:
            pass
    out["rows_pg"] = exec_step(pg, f"SELECT count(*) FROM {t}")
    out["rows_es"] = exec_step(es, f"SELECT count(*) FROM {t}")
    pg2.close()
    es2.close()
    pg.close()
    es.close()
    return out


def main():
    filt = sys.argv[1] if len(sys.argv) > 1 else ""
    pg, es = connect_pair()
    reset_pg_public(pg)
    out = []
    for fn in CASES:
        if filt and filt not in fn.__name__:
            continue
        out.append(fn())
    print(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    main()
