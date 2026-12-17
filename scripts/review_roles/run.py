"""Adversarial roles differential probes: esuyo (port 19810) vs real PG18 (19800).

Each probe sets up an identical world on both, executes the same statement as
the same kind of role, and compares allowed/denied + SQLSTATE class. Results
are written to results/roles-report.json and printed as they run.
"""
from __future__ import annotations
import os, sys, traceback
import util

R = util.Result()
OUT = os.path.join(os.path.dirname(__file__), "results", "roles-report.json")

MEMBERSHIPS = ["GRANT own_r TO mem_r", "GRANT own_r TO noinh_r"]


def setup_world(memberships=True, public_select=False):
    util.fresh_world_pg()
    util.fresh_world_es()
    if memberships:
        for sql in MEMBERSHIPS:
            try: util.pgconn().execute(sql)
            except Exception: pass
            try: util.esconn().execute(sql)
            except Exception: pass
    if public_select:
        util.pgconn().execute("GRANT SELECT ON t TO PUBLIC")
        util.esconn().execute("GRANT SELECT ON t TO PUBLIC")


def cmp(group, label, sql, user, es_pw="pw", pg_user=None, reset=True, memberships=True,
        public_select=False):
    if reset:
        setup_world(memberships=memberships, public_select=public_select)
    pu = pg_user or user
    pg = util.outcome(lambda: util.pgconn(pu).execute(sql))
    es = util.outcome(lambda: util.esconn(user, es_pw).execute(sql))
    sev = R.add(group, label, pg, es)
    util.show(f"{group}/{label} [{user}]", pg, es, sev, R.rows[-1]["note"])
    return sev


def sc_basic_matrix():
    g = "basic"
    users = ["plain_r", "mem_r", "noinh_r", "super_r"]
    stmts = [
        ("select",       "SELECT a FROM t"),
        ("insert",       "INSERT INTO t VALUES (9,'z',9.5)"),
        ("update",       "UPDATE t SET a=9 WHERE a=1"),
        ("delete",       "DELETE FROM t WHERE a=1"),
        ("view_select",  "SELECT a FROM v"),
        ("udf_call",     "SELECT f(1)"),
        ("seq_nextval",  "SELECT nextval('s')"),
    ]
    for u in users:
        for name, sql in stmts:
            cmp(g, name, sql, u)


def sc_ddl():
    g = "ddl"
    # owner-only DDL: use a copy table so state changes are isolated
    for u in ["plain_r", "mem_r", "noinh_r", "super_r"]:
        for name, sql in [
            ("truncate",     "TRUNCATE t"),
            ("create_index", "CREATE INDEX ix2 ON t(b)"),
            ("alter_add",    "ALTER TABLE t ADD COLUMN d LONG" if u != "plain_r" else "ALTER TABLE t ADD COLUMN d int"),
            ("vacuum",       "VACUUM t"),
            ("drop_table",   "DROP TABLE t"),
        ]:
            cmp(g, name, sql, u, reset=True)


def sc_public_grant():
    g = "public"
    setup_world(memberships=False, public_select=True)
    for u in ["plain_r", "mem_r"]:
        for name, sql in [("select", "SELECT a FROM t"), ("insert", "INSERT INTO t VALUES (9,'z',9.5)")]:
            cmp(g, name, sql, u, reset=False)


def sc_noinherit_setrole():
    g = "noinherit"
    # NOINHERIT member must still be able to SET ROLE to the granted role (PG)
    setup_world()
    for sql in ["SET ROLE own_r", "SELECT a FROM t"]:
        pg = util.outcome(lambda: (util.pgconn("noinh_r").execute("SET ROLE own_r"),
                                   util.pgconn("noinh_r").execute("SELECT a FROM t"))[1]) if sql.startswith("SELECT") else util.outcome(lambda: util.pgconn("noinh_r").execute(sql))
        es = util.outcome(lambda: util.esconn("noinh_r", "pw").execute(sql))
        sev = R.add(g, sql, pg, es)
        util.show(f"{g}/{sql}", pg, es, sev, R.rows[-1]["note"])


def sc_setrole_escalation():
    g = "setrole"
    setup_world()
    cases = [
        ("setrole_super_notmember", "SET ROLE super_r", "plain_r"),
        ("setrole_super_member",    "SET ROLE super_r", "mem_r"),
        ("set_session_auth_self",   "SET SESSION AUTHORIZATION plain_r", "plain_r"),
        ("set_session_auth_super",  "SET SESSION AUTHORIZATION super_r", "plain_r"),
        ("setrole_nonexistent",     "SET ROLE ghost", "plain_r"),
    ]
    for label, sql, u in cases:
        cmp(g, label, sql, u, reset=False)


def sc_stale_grants():
    g = "stale"
    # GRANT SELECT to plain_r, DROP+CREATE t, verify grant is gone
    setup_world(memberships=False)
    for side, connf in [("pg", lambda: util.pgconn()), ("es", lambda: util.esconn())]:
        c = connf()
        c.execute("GRANT SELECT ON t TO plain_r")
    # drop and recreate on both
    util.pgconn().execute("DROP TABLE t")
    util.pgconn().execute("CREATE TABLE t (a int, b text, c double precision)")
    util.esconn().execute("DROP TABLE t")
    util.esconn().execute("CREATE TABLE t (a LONG, b SYMBOL, c DOUBLE)")
    for u in ["plain_r"]:
        pg = util.outcome(lambda: util.pgconn(u).execute("SELECT a FROM t"))
        es = util.outcome(lambda: util.esconn(u, "pw").execute("SELECT a FROM t"))
        sev = R.add(g, "grant_after_recreate", pg, es)
        util.show(f"{g}/grant_after_recreate", pg, es, sev, R.rows[-1]["note"])


def sc_column():
    g = "column"
    setup_world(memberships=False)
    util.pgconn().execute("GRANT SELECT (a,b) ON t TO plain_r")
    util.esconn().execute("GRANT SELECT (a,b) ON t TO plain_r")
    cases = [
        ("simple_ab",   "SELECT a,b FROM t"),
        ("simple_c",    "SELECT c FROM t"),
        ("star",        "SELECT * FROM t"),
        ("cte",         "WITH x AS (SELECT c FROM t) SELECT * FROM x"),
        ("derived",     "SELECT c FROM (SELECT c FROM t) d"),
        ("subquery",    "SELECT a FROM t WHERE c IN (SELECT c FROM t)"),
        ("union",       "SELECT a FROM t UNION SELECT c::int FROM t"),
        ("where_c",     "SELECT a FROM t WHERE c > 1"),
    ]
    for name, sql in cases:
        cmp(g, name, sql, "plain_r", reset=False)


def sc_returning():
    g = "returning"
    setup_world(memberships=False)
    # grant INSERT only (no SELECT); INSERT..RETURNING needs SELECT on returned cols
    util.pgconn().execute("GRANT INSERT ON t TO plain_r")
    util.esconn().execute("GRANT INSERT ON t TO plain_r")
    cases = [
        ("insert_returning_star", "INSERT INTO t VALUES (9,'z',9.5) RETURNING *"),
        ("insert_returning_a",    "INSERT INTO t VALUES (9,'z',9.5) RETURNING a"),
        ("insert_plain",          "INSERT INTO t VALUES (9,'z',9.5)"),
    ]
    for name, sql in cases:
        cmp(g, name, sql, "plain_r", reset=False)


def sc_copy():
    g = "copy"
    setup_world(memberships=False)
    util.pgconn().execute("GRANT SELECT ON t TO plain_r")
    util.esconn().execute("GRANT SELECT ON t TO plain_r")
    # COPY TO needs SELECT; COPY FROM needs INSERT. Use stdio via psycopg copy.
    def pg_copy_to(sql):
        with util.pgconn("plain_r").cursor() as cur:
            with cur.copy(sql) as cp:
                return cp.read()[:10]
    def es_copy_to(sql):
        with util.esconn("plain_r", "pw").cursor() as cur:
            with cur.copy(sql) as cp:
                return cp.read()[:10]
    for name, sql in [
        ("copy_to",   "COPY t TO STDOUT"),
        ("copy_query","COPY (SELECT a FROM t) TO STDOUT"),
    ]:
        pg = util.outcome(lambda: pg_copy_to(sql))
        es = util.outcome(lambda: es_copy_to(sql))
        sev = R.add(g, name, pg, es)
        util.show(f"{g}/{name}", pg, es, sev, R.rows[-1]["note"])


def sc_catalog():
    g = "catalog"
    setup_world(memberships=False)
    cases = [
        ("pg_authid_rolpassword", "SELECT rolname,rolpassword FROM pg_authid"),
        ("pg_roles_rolpassword",  "SELECT rolname,rolpassword FROM pg_roles"),
        ("verifier_fn",           "SELECT esuyo_role_verifier('super_r')"),
        ("has_priv",              "SELECT has_table_privilege('t','SELECT')"),
        ("pg_stat_activity",      "SELECT query FROM pg_stat_activity"),
    ]
    for name, sql in cases:
        cmp(g, name, sql, "plain_r", reset=False)


def sc_ddl_escalation():
    g = "escalate"
    setup_world(memberships=False)
    cases = [
        ("alter_self_superuser", "ALTER ROLE plain_r SUPERUSER", "plain_r"),
        ("create_superuser",     "CREATE ROLE evil SUPERUSER LOGIN PASSWORD 'x'", "mgr_r"),
        ("grant_nonowner",       "GRANT SELECT ON t TO mem_r", "plain_r"),
        ("alter_owner_self",     "ALTER TABLE t OWNER TO plain_r", "plain_r"),
        ("drop_last_super",      "DROP ROLE super_r", "plain_r"),
    ]
    for name, sql, u in cases:
        cmp(g, name, sql, u, reset=False)


def sc_explain():
    g = "explain"
    setup_world(memberships=False)
    cases = [
        ("explain",         "EXPLAIN SELECT a FROM t"),
        ("explain_analyze", "EXPLAIN ANALYZE SELECT a FROM t"),
    ]
    for name, sql in cases:
        cmp(g, name, sql, "plain_r", reset=False)


SCENARIOS = [
    sc_basic_matrix, sc_ddl, sc_public_grant, sc_noinherit_setrole,
    sc_setrole_escalation, sc_stale_grants, sc_column, sc_returning,
    sc_copy, sc_catalog, sc_ddl_escalation, sc_explain,
]


def main():
    only = sys.argv[1:]
    for fn in SCENARIOS:
        if only and fn.__name__ not in only:
            continue
        try:
            print(f"\n===== {fn.__name__} =====", flush=True)
            fn()
        except Exception:
            print(f"!! scenario {fn.__name__} crashed:\n{traceback.format_exc()}", flush=True)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    R.save(OUT)
    print("\n===== SUMMARY =====")
    print(R.summary())
    print("Defects:")
    for r in R.defects():
        print(f"  [{r['severity']}] {r['group']}/{r['label']}: {r['note']}")
    print("saved:", OUT)


if __name__ == "__main__":
    main()
