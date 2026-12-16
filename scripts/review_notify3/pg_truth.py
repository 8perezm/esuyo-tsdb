"""Ground-truth PostgreSQL 18.7 lock behaviour on error paths.

Uses the raw wire protocol (same shape as the esuyo probes) so driver
transaction magic cannot affect the result.
"""
import sys
import time

import psycopg

import os
from rn3 import Raw, code, conn, err_code, err_msg, kinds, ready_status, sql, PG_PORT

TARGET = int(os.environ.get("RN3_TARGET", str(PG_PORT)))
TUSER = "miguel" if TARGET == PG_PORT else "esuyo"
TDB = "postgres" if TARGET == PG_PORT else "esuyo"


def pg_conn(autocommit=True):
    return conn(TARGET, autocommit=autocommit, user=TUSER, dbname=TDB)


def raw():
    return Raw(port=TARGET, user=TUSER, dbname=TDB)


def b_nowait(table):
    with pg_conn() as b:
        try:
            sql(b, f"SELECT * FROM {table} FOR UPDATE NOWAIT")
            return "ok"
        except Exception as e:
            return code(e)


def locks():
    with pg_conn() as c:
        rows = sql(
            c,
            "SELECT c.relname, l.mode, l.granted FROM pg_locks l "
            "JOIN pg_class c ON c.oid=l.relation "
            "WHERE l.locktype IN ('tuple','relation') AND c.relname IN ('q','u') "
            "ORDER BY 1,2,3",
        )
        return [tuple(str(x) for x in r) for r in rows]


def setup():
    a = raw()
    a.simple("DROP TABLE IF EXISTS q, u")
    a.simple("CREATE TABLE q(id int primary key, v int)")
    a.simple("CREATE TABLE u(id int primary key, v int)")
    a.simple("INSERT INTO q VALUES (1,10),(2,20)")
    a.simple("INSERT INTO u VALUES (1,10)")
    a.close()


def rep(name, result):
    print(f"{name}: {result}", flush=True)


def show(prefix, msgs):
    rep(prefix + ".kinds", kinds(msgs))
    rep(prefix + ".code", err_code(msgs))
    rep(prefix + ".status", ready_status(msgs))


def test_raw_simple_error():
    a = raw()
    a.simple("BEGIN")
    m = a.simple("SELECT * FROM q FOR UPDATE")
    rep("raw_simple.lockq_initial", b_nowait("q"))
    m = a.simple("SELECT * FROM no_such_table")
    show("raw_simple.error", m)
    rep("raw_simple.b_during_aborted", b_nowait("q"))
    rep("raw_simple.locks", locks())
    a.simple("ROLLBACK")
    rep("raw_simple.b_after_rollback", b_nowait("q"))
    a.close()


def test_raw_ext_parse_error():
    a = raw()
    a.simple("BEGIN")
    a.simple("SELECT * FROM q FOR UPDATE")
    rep("ext_parse.b_initial", b_nowait("q"))
    a.send_extended([a.parse("", "SELECT * FROM"), a.sync()])
    m = a.read_until_ready()
    show("ext_parse.error", m)
    rep("ext_parse.b_during", b_nowait("q"))
    rep("ext_parse.locks", locks())
    a.simple("ROLLBACK")
    rep("ext_parse.b_after_rollback", b_nowait("q"))
    a.close()


def test_raw_ext_bind_error():
    a = raw()
    a.simple("BEGIN")
    a.simple("SELECT * FROM q FOR UPDATE")
    a.send_extended([
        a.parse("", "INSERT INTO q(id,v) VALUES ($1,$2)", oids=(23, 23)),
        a.bind("", "", ["abc", "1.5"]),
        a.execute(""),
        a.sync(),
    ])
    m = a.read_until_ready()
    show("ext_bind.error", m)
    rep("ext_bind.msg", err_msg(m))
    rep("ext_bind.b_during", b_nowait("q"))
    rep("ext_bind.locks", locks())
    a.simple("ROLLBACK")
    rep("ext_bind.b_after_rollback", b_nowait("q"))
    a.close()


def test_raw_savepoint():
    a = raw()
    a.simple("BEGIN")
    a.simple("SELECT * FROM q FOR UPDATE")
    a.simple("SAVEPOINT s1")
    a.simple("SELECT * FROM u FOR UPDATE")
    rep("savepoint.b_q_before_error", b_nowait("q"))
    rep("savepoint.b_u_before_error", b_nowait("u"))
    m = a.simple("SELECT * FROM no_such_table")
    show("savepoint.error", m)
    rep("savepoint.b_q_after_error", b_nowait("q"))
    rep("savepoint.b_u_after_error", b_nowait("u"))
    rep("savepoint.locks_after_error", locks())
    m = a.simple("ROLLBACK TO SAVEPOINT s1")
    show("savepoint.rbto", m)
    rep("savepoint.b_q_after_rbto", b_nowait("q"))
    rep("savepoint.b_u_after_rbto", b_nowait("u"))
    rep("savepoint.locks_after_rbto", locks())
    a.simple("ROLLBACK")
    rep("savepoint.b_q_after_rollback", b_nowait("q"))
    rep("savepoint.b_u_after_rollback", b_nowait("u"))
    a.close()


def test_raw_savepoint_then_lock_then_error_statement():
    a = raw()
    a.simple("BEGIN")
    a.simple("SAVEPOINT s1")
    a.simple("SELECT * FROM q FOR UPDATE")
    rep("sp2.b_q_before_error", b_nowait("q"))
    m = a.simple("SELECT 1/0")
    show("sp2.error", m)
    rep("sp2.b_q_after_error", b_nowait("q"))
    a.simple("ROLLBACK TO SAVEPOINT s1")
    rep("sp2.b_q_after_rbto", b_nowait("q"))
    a.simple("ROLLBACK")
    a.close()


def test_raw_failed_statement_lock_arbitrary():
    # Take a lock via a successful statement that also errors late?
    # PG evaluates projection before LockRows, so instead lock via a
    # CTE/planner-independent path: lock table, then error in same tx.
    a = raw()
    a.simple("BEGIN")
    a.simple("LOCK TABLE u IN ROW EXCLUSIVE MODE")
    # LOCK TABLE succeeds; then error releases/holds? Check relation lock.
    m = a.simple("SELECT 1/0")
    show("lock_rel.error", m)
    rep("lock_rel.locks", locks())
    a.simple("ROLLBACK")
    a.close()


def main():
    setup()
    test_raw_simple_error()
    test_raw_ext_parse_error()
    test_raw_ext_bind_error()
    test_raw_savepoint()
    test_raw_savepoint_then_lock_then_error_statement()
    test_raw_failed_statement_lock_arbitrary()


if __name__ == "__main__":
    main()

