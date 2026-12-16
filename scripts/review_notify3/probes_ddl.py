"""N6 DDL lock coverage + WriterUpdate/DDL races + TRUNCATE atomicity."""
import os
import sys
import time
import traceback

sys.path.insert(0, os.path.dirname(__file__))
from rn2 import NEW_PORT, PG_PORT, conn, sql, code, res, Raw, err_code, ready_status, wait_until

NEW = NEW_PORT
PG = PG_PORT


def reset_new():
    with conn(NEW) as c:
        for tbl in ("t", "u", "c", "w"):
            sql(c, f"DROP TABLE IF EXISTS {tbl}")
        sql(c, "CREATE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)")
        sql(c, "CREATE TABLE u (ts TIMESTAMP, id LONG, v DOUBLE)")
        sql(c, "INSERT INTO t VALUES ('2026-12-11 10:00:00',1,10)")
        sql(c, "INSERT INTO u VALUES ('2026-12-11 10:00:00',1,20)")


def attempt_ddl(new, ddl, setup_extra=None, timeout_ms=400):
    """A holds FOR UPDATE on t; B runs ddl with statement_timeout.
    Returns (outcome, detail): outcome = 'blocked' (57014), 'ok', or error code."""
    reset_new()
    if setup_extra:
        with conn(NEW) as c:
            for s in setup_extra:
                sql(c, s)
    a = conn(NEW, autocommit=False)
    a.autocommit = True
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM t FOR UPDATE")
    b = conn(NEW)
    sql(b, f"SET statement_timeout = '{timeout_ms}ms'")
    t0 = time.time()
    outcome = None
    detail = None
    try:
        with b.cursor() as cur:
            cur.execute(ddl)
        outcome = "ok"
        try:
            detail = b.notices if hasattr(b, "notices") else None
        except Exception:
            pass
    except Exception as e:
        ec = code(e)
        outcome = "blocked" if ec == "57014" else (ec or "error")
        detail = str(e).splitlines()[0][:100]
    dur = time.time() - t0
    b.close()
    # Does A still hold lock? check another NOWAIT
    try:
        with a.cursor() as cur:
            cur.execute("SELECT 1")
        aok = True
    except Exception:
        aok = False
    return outcome, dur, detail


def t_n6_ddl_locks():
    print("=== N6 DDL vs explicit FOR UPDATE lock ===", flush=True)
    cases = [
        ("ALTER TABLE", "ALTER TABLE t ADD COLUMN z LONG"),
        ("TRUNCATE", "TRUNCATE TABLE t"),
        ("DROP TABLE", "DROP TABLE t"),
        ("RENAME TABLE", "ALTER TABLE t RENAME TO t_renamed"),
        ("VACUUM FULL", "VACUUM FULL t"),
        ("DROP INDEX", None),  # needs index setup
        ("CREATE OR REPLACE TABLE", "CREATE OR REPLACE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)"),
        ("SEAL", "SEAL TABLE c FOR DATE '2026-12-11'"),
        ("COMPRESS", "COMPRESS TABLE c FOR DATE '2026-12-11'"),
    ]
    for label, ddl in cases:
        extra = None
        if label == "DROP INDEX":
            extra = ["CREATE INDEX idx_t_id ON t (id)"]
            ddl = "DROP INDEX idx_t_id"
        if label in ("SEAL", "COMPRESS"):
            extra = [
                "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, v DOUBLE) CLUSTER BY (sym)",
                "INSERT INTO c VALUES ('2026-12-10 10:00:00','A',1),('2026-12-10 11:00:00','B',2)",
            ]
            ddl = ddl.replace("2026-12-11", "2026-12-10")
        try:
            out, dur, detail = attempt_ddl(NEW, ddl, extra)
            print(f"  new {label:26} -> {out} in {dur:.2f}s {detail or ''}", flush=True)
            if label in ("ALTER TABLE", "TRUNCATE", "DROP TABLE", "RENAME TABLE",
                         "VACUUM FULL", "DROP INDEX"):
                res(f"new {label} blocks behind FOR UPDATE", out == "blocked",
                    "blocked (57014)", (out, round(dur, 2)), "HIGH")
            else:
                res(f"new {label} respects FOR UPDATE lock", out == "blocked",
                    "blocked (57014)", (out, round(dur, 2)), "MEDIUM")
        except Exception:
            traceback.print_exc()
            try:
                with conn(NEW) as cx:
                    sql(cx, "ROLLBACK")
            except Exception:
                pass


def t_ddl_timeout_cleanup():
    print("=== DDL waiter timeout cleanup ===", flush=True)
    reset_new()
    a = conn(NEW)
    sql(a, "BEGIN"); sql(a, "SELECT * FROM t FOR UPDATE")
    b = conn(NEW)
    sql(b, "SET statement_timeout = '300ms'")
    sql(b, "BEGIN")
    ec = None
    try:
        sql(b, "ALTER TABLE t ADD COLUMN z LONG")
    except Exception as e:
        ec = code(e)
    sql(b, "ROLLBACK")
    a.close()
    # now no one holds row lock; DDL must work
    b2 = conn(NEW)
    out = "ok"
    try:
        sql(b2, "ALTER TABLE t ADD COLUMN z LONG")
    except Exception as e:
        out = code(e) or str(e)[:60]
    print(f"  new ddl-timeout err={ec}, free-now={out}", flush=True)
    res("new DDL timeout releases AccessExclusive", ec == "57014" and out == "ok",
        ("57014", "ok"), (ec, out), "MEDIUM")
    a.close(); b.close(); b2.close()


def t_truncate_multitable_atomic():
    print("=== TRUNCATE multi-table atomicity + timeout ===", flush=True)
    reset_new()
    a = conn(NEW)
    sql(a, "BEGIN"); sql(a, "SELECT * FROM u FOR UPDATE")
    b = conn(NEW)
    sql(b, "SET statement_timeout = '300ms'")
    sql(b, "BEGIN")
    ec = None
    try:
        sql(b, "TRUNCATE TABLE t, u")
    except Exception as e:
        ec = code(e)
    sql(b, "ROLLBACK")
    # check t not truncated while a still holds u
    rows_t = sql(a, "SELECT count(*) FROM t")
    # release a, check no residual locks and truncate works
    sql(a, "ROLLBACK")
    b2 = conn(NEW)
    try:
        sql(b2, "TRUNCATE TABLE t, u")
        ok_after = True
    except Exception as e:
        ok_after = f"{code(e)} {str(e)[:50]}"
    print(f"  new truncate timeout err={ec}, t_rows={rows_t}, after_release={ok_after}", flush=True)
    res("new TRUNCATE multi-table timeout: no partial truncate",
        ec == "57014" and rows_t and rows_t[0][0] == 1, ("57014", 1), (ec, rows_t), "HIGH")
    res("new TRUNCATE after release works (no lock leak)", ok_after is True, True, ok_after, "MEDIUM")
    a.close(); b.close(); b2.close()


def race_case(label, tx1_sqls, ddl_sqls, check_sql="SELECT id, v FROM t ORDER BY id", extra_setup=None):
    reset_new()
    if extra_setup:
        with conn(NEW) as c:
            for s in extra_setup:
                sql(c, s)
    a = conn(NEW)
    b = conn(NEW)
    sql(b, "SET statement_timeout = '600ms'")
    sql(a, "BEGIN")
    for s in tx1_sqls:
        sql(a, s)
    ddl_err = None
    t0 = time.time()
    for s in ddl_sqls:
        try:
            sql(b, s)
        except Exception as e:
            ddl_err = code(e)
    ddl_dur = time.time() - t0
    commit_err = None
    try:
        sql(a, "COMMIT")
    except Exception as e:
        commit_err = code(e)
        try:
            sql(a, "ROLLBACK")
        except Exception:
            pass
    a.close()
    check = None
    check_err = None
    try:
        c2 = conn(NEW)
        check = sql(c2, check_sql)
        c2.close()
    except Exception as e:
        check_err = code(e) or str(e)[:80]
    print(f"  new {label}: ddl_err={ddl_err} ddl_dur={ddl_dur:.2f}s commit_err={commit_err} "
          f"data={check} check_err={check_err}", flush=True)
    b.close()
    return ddl_err, commit_err, check, check_err


def t_writer_ddl_races():
    print("=== WriterUpdate (explicit UPDATE/DELETE) vs DDL ===", flush=True)
    # 1. UPDATE then DROP+CREATE same name
    ddl_err, commit_err, data, _ = race_case(
        "explicit UPDATE vs DROP+CREATE same name",
        ["UPDATE t SET v = 99 WHERE id = 1"],
        ["DROP TABLE t",
         "CREATE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)",
         "INSERT INTO t VALUES ('2026-12-12 10:00:00', 2, 200)"],
    )
    res("explicit UPDATE + DROP/CREATE: tx1 gets 40001 or DDL blocks",
        ddl_err == "57014" or commit_err == "40001",
        "DDL blocked or commit 40001", (ddl_err, commit_err), "HIGH")
    if data is not None:
        res("explicit UPDATE + DROP/CREATE: new table not polluted by old tx",
            all(str(r[0]) == "2" for r in data), "only row id=2", data, "HIGH")

    # 2. UPDATE then ALTER ADD COLUMN
    ddl_err, commit_err, data, _ = race_case(
        "explicit UPDATE vs ALTER ADD COLUMN",
        ["UPDATE t SET v = 99 WHERE id = 1"],
        ["ALTER TABLE t ADD COLUMN z LONG DEFAULT 7"],
        check_sql="SELECT id, v, z FROM t ORDER BY id",
    )
    res("explicit UPDATE + ALTER: DDL blocks or commit 40001",
        ddl_err == "57014" or commit_err == "40001",
        "DDL blocked or commit 40001", (ddl_err, commit_err), "HIGH")

    # 3. UPDATE then TRUNCATE
    ddl_err, commit_err, data, _ = race_case(
        "explicit UPDATE vs TRUNCATE",
        ["UPDATE t SET v = 99 WHERE id = 1"],
        ["TRUNCATE TABLE t"],
    )
    res("explicit UPDATE + TRUNCATE: DDL blocks or commit 40001",
        ddl_err == "57014" or commit_err == "40001",
        "DDL blocked or commit 40001", (ddl_err, commit_err), "HIGH")
    if ddl_err is None and commit_err is None and data:
        print(f"  WARNING: truncate ran concurrently, final rows={data}", flush=True)

    # 4. DELETE then DROP+CREATE
    ddl_err, commit_err, data, _ = race_case(
        "explicit DELETE vs DROP+CREATE same name",
        ["DELETE FROM t WHERE id = 1"],
        ["DROP TABLE t",
         "CREATE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)",
         "INSERT INTO t VALUES ('2026-12-12 10:00:00', 2, 200)"],
    )
    res("explicit DELETE + DROP/CREATE: DDL blocks or commit 40001",
        ddl_err == "57014" or commit_err == "40001",
        "DDL blocked or commit 40001", (ddl_err, commit_err), "HIGH")
    if data is not None:
        res("explicit DELETE + DROP/CREATE: new table not polluted",
            all(str(r[0]) == "2" for r in data), "only row id=2", data, "HIGH")

    # 5. Staged INSERT then ALTER ADD COLUMN
    ddl_err, commit_err, data, _ = race_case(
        "staged INSERT vs ALTER ADD COLUMN",
        ["INSERT INTO t VALUES ('2026-12-12 10:00:00', 2, 200)"],
        ["ALTER TABLE t ADD COLUMN z LONG DEFAULT 7"],
        check_sql="SELECT id, v, z FROM t ORDER BY id",
    )
    print(f"  staged INSERT + ALTER: ddl={ddl_err} commit={commit_err} rows={data}", flush=True)

    # 6. UPDATE in tx then SEAL / COMPRESS / CREATE OR REPLACE (new only)
    for label, ddl in [
        ("explicit UPDATE vs CREATE OR REPLACE TABLE",
         "CREATE OR REPLACE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)"),
    ]:
        ddl_err, commit_err, data, _ = race_case(
            label,
            ["UPDATE t SET v = 99 WHERE id = 1"],
            [ddl],
        )
        res(f"{label}: DDL blocked or commit 40001",
            ddl_err == "57014" or commit_err == "40001",
            "DDL blocked or commit 40001", (ddl_err, commit_err), "HIGH")
        print(f"  {label} final rows={data}", flush=True)


def t_pg_oracle_races():
    print("=== PG18 oracle: explicit UPDATE vs ALTER/DROP ===", flush=True)
    with conn(PG, user="postgres", dbname="postgres") as c:
        sql(c, "DROP TABLE IF EXISTS t")
        sql(c, "CREATE TABLE t (ts TIMESTAMP, id BIGINT, v DOUBLE PRECISION)")
        sql(c, "INSERT INTO t VALUES ('2026-12-11 10:00:00',1,10)")
    a = conn(PG, user="postgres", dbname="postgres")
    b = conn(PG, user="postgres", dbname="postgres")
    sql(b, "SET statement_timeout = '600ms'")
    sql(a, "BEGIN")
    sql(a, "UPDATE t SET v = 99 WHERE id = 1")
    ddl_err = None
    try:
        sql(b, "ALTER TABLE t ADD COLUMN z BIGINT DEFAULT 7")
    except Exception as e:
        ddl_err = code(e)
    try:
        sql(a, "COMMIT")
    except Exception as e:
        print("  pg commit err", code(e))
    rows = sql(b, "SELECT id, v FROM t")
    print(f"  pg explicit UPDATE vs ALTER: ddl_err={ddl_err} rows={rows}", flush=True)
    res("pg oracle: ALTER blocks behind UPDATE (57014)",
        ddl_err == "57014", "57014", ddl_err, "ORACLE")
    a.close(); b.close()


def load_big(n=400000):
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS big")
        sql(c, "CREATE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)")
        with c.cursor() as cur:
            with cur.copy("COPY big FROM STDIN") as cp:
                chunk = []
                for i in range(1, n + 1):
                    chunk.append(f"2026-12-11 10:00:00\t{i}\t{i}\n")
                    if len(chunk) >= 10000:
                        cp.write("".join(chunk)); chunk = []
                if chunk:
                    cp.write("".join(chunk))


def t_slow_scan_races():
    import threading
    print("=== Slow UPDATE/DELETE scan vs DDL ===", flush=True)
    scenarios = [
        ("autocommit UPDATE vs ALTER", "UPDATE big SET v = v + 1",
         "ALTER TABLE big ADD COLUMN z LONG DEFAULT 7", False),
        ("autocommit UPDATE vs DROP", "UPDATE big SET v = v + 1",
         "DROP TABLE big", False),
        ("autocommit DELETE vs CREATE OR REPLACE", "DELETE FROM big",
         "CREATE OR REPLACE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)", False),
        ("autocommit DELETE vs TRUNCATE", "DELETE FROM big",
         "TRUNCATE TABLE big", False),
        ("explicit-tx UPDATE vs ALTER", "UPDATE big SET v = v + 1",
         "ALTER TABLE big ADD COLUMN z LONG DEFAULT 7", True),
        ("explicit-tx UPDATE vs DROP", "UPDATE big SET v = v + 1",
         "DROP TABLE big", True),
        ("explicit-tx DELETE vs ALTER", "DELETE FROM big",
         "ALTER TABLE big ADD COLUMN z LONG DEFAULT 7", True),
    ]
    for label, stmt, ddl, explicit in scenarios:
        load_big()
        a = conn(NEW)
        b = conn(NEW)
        sql(b, "SET statement_timeout = '1500ms'")
        if explicit:
            sql(a, "BEGIN")
        stmt_out = {}

        def run_stmt():
            t0 = time.time()
            try:
                sql(a, stmt)
                stmt_out["res"] = ("ok", round(time.time() - t0, 2))
            except Exception as e:
                stmt_out["res"] = (code(e) or str(e)[:60], round(time.time() - t0, 2))

        th = threading.Thread(target=run_stmt, daemon=True)
        th.start()
        time.sleep(0.02)
        ddl_err = None
        t1 = time.time()
        try:
            sql(b, ddl)
        except Exception as e:
            ddl_err = code(e) or str(e)[:60]
        ddl_dur = time.time() - t1
        th.join(timeout=10)
        commit_err = None
        if explicit:
            try:
                sql(a, "COMMIT")
            except Exception as e:
                commit_err = code(e) or str(e)[:60]
                try:
                    sql(a, "ROLLBACK")
                except Exception:
                    pass
        check = None
        try:
            c2 = conn(NEW)
            check = sql(c2, "SELECT count(*) FROM big")
            c2.close()
        except Exception as e:
            check = ("ERR", code(e) or str(e)[:60])
        print(f"  new {label}: stmt={stmt_out.get('res')} ddl={ddl_err} "
              f"ddl_dur={ddl_dur:.2f}s commit={commit_err} count={check}", flush=True)
        sres = stmt_out.get("res", (None, None))[0]
        res(f"{label}: racing statement gets 40001 or DDL waits",
            sres == "40001" or ddl_err == "57014",
            "40001 or DDL blocked", (sres, ddl_err), "HIGH")
        a.close(); b.close()


def main():
    which = sys.argv[1:] or ["all"]
    tests = [
        ("slow", t_slow_scan_races),
        ("n6", t_n6_ddl_locks),
        ("timeout", t_ddl_timeout_cleanup),
        ("truncate", t_truncate_multitable_atomic),
        ("races", t_writer_ddl_races),
        ("pg", t_pg_oracle_races),
    ]
    for name, fn in tests:
        if "all" in which or name in which:
            try:
                fn()
            except Exception:
                traceback.print_exc()
    print("=== DONE probes_ddl ===", flush=True)


if __name__ == "__main__":
    main()
